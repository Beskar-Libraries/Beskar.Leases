using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Memory.Results;
using Npgsql;
using NpgsqlTypes;

namespace Beskar.Leases.PostgreSql;

/// <summary>
/// Cluster-ready PostgreSQL <see cref="ILeaseStore"/> powered by <see cref="NpgsqlDataSource"/>,
/// single-roundtrip pipelined <see cref="NpgsqlBatch"/> atomic CTEs, authoritative database server UTC timestamps,
/// strictly monotonic fencing tokens, reader-writer upgrade/downgrade, counting semaphores, owner bulk-revocation,
/// and optional <c>UNLOGGED</c> active-holders tables.
/// </summary>
public sealed class PostgreSqlLeaseStore : ILeaseStore
{
   private readonly NpgsqlDataSource _dataSource;
   private readonly bool _ownsDataSource;
   private readonly PostgreSqlLeaseStoreOptions _options;
   private readonly TimeProvider _timeProvider;
   private readonly SemaphoreSlim _initGate = new(1, 1);
   private volatile bool _initialized;
   private int _disposed;

   /// <summary>Initializes a new <see cref="PostgreSqlLeaseStore"/>.</summary>
   public PostgreSqlLeaseStore(PostgreSqlLeaseStoreOptions options, TimeProvider? timeProvider = null)
   {
      ArgumentNullException.ThrowIfNull(options);

      var cloned = options.Clone();
      Sql = new PostgreSqlLeaseSql(cloned.SchemaName, cloned.TablePrefix, cloned.UseUnloggedTables);

      if (cloned.DataSource is not null)
      {
         _dataSource = cloned.DataSource;
         _ownsDataSource = false;
      }
      else if (!string.IsNullOrWhiteSpace(cloned.ConnectionString))
      {
         _dataSource = NpgsqlDataSource.Create(cloned.ConnectionString);
         _ownsDataSource = true;
      }
      else
      {
         throw new ArgumentException("Either DataSource or ConnectionString must be provided.", nameof(options));
      }

      _options = cloned;
      _timeProvider = timeProvider ?? TimeProvider.System;
   }

   /// <summary>Gets the precompiled SQL catalog used by this store.</summary>
   public PostgreSqlLeaseSql Sql { get; }

   /// <summary>Creates the lease schema tables and indexes if they do not exist.</summary>
   public async ValueTask EnsureSchemaAsync(CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         throw new ObjectDisposedException(nameof(PostgreSqlLeaseStore));
      }

      if (_initialized)
      {
         return;
      }

      await _initGate.WaitAsync(ct).ConfigureAwait(false);

      try
      {
         if (Volatile.Read(ref _disposed) != 0)
         {
            throw new ObjectDisposedException(nameof(PostgreSqlLeaseStore));
         }

         if (_initialized)
         {
            return;
         }

         var (classId, objId) = PostgreSqlLeaseSql.ComputeSchemaLockKey(Sql.SchemaName, Sql.TablePrefix, "ddl");
         await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
         await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

         await using (var lockCmd = new NpgsqlCommand(Sql.AdvisoryXactLockSql, conn, tx))
         {
            lockCmd.Parameters.AddWithValue("lockClassId", NpgsqlDbType.Integer, classId);
            lockCmd.Parameters.AddWithValue("lockObjId", NpgsqlDbType.Integer, objId);
            await lockCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
         }

         await using (var ddlCmd = new NpgsqlCommand(Sql.CreateSchemaSql, conn, tx))
         {
            await ddlCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
         }

         await tx.CommitAsync(ct).ConfigureAwait(false);
         _initialized = true;
      }
      finally
      {
         _initGate.Release();
      }
   }

   /// <inheritdoc />
   public async ValueTask<Result<LeaseGrant, LeaseError>> TryAcquireAsync(
      LeaseAcquireRequest request,
      CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      var validation = LeaseValidation.ValidateAcquireParameters(
         request.Resource,
         request.Mode,
         request.OwnerId,
         request.LeaseId,
         request.Ttl,
         request.MaxConcurrency,
         request.Metadata);

      if (validation.Failed)
      {
         return new(validation.Error);
      }

      try
      {
         await EnsureInitializedIfEnabledAsync(ct).ConfigureAwait(false);

         var effectiveMax = request.Mode == LeaseMode.Semaphore ? request.MaxConcurrency : 1;
         var (lockClassId, lockObjId) = PostgreSqlLeaseSql.ComputeTransactionLockKey(Sql.SchemaName, Sql.TablePrefix, request.Resource);

         await using var batch = _dataSource.CreateBatch();

         batch.BatchCommands.Add(new NpgsqlBatchCommand("BEGIN;"));

         var lockBatchCmd = new NpgsqlBatchCommand(Sql.AdvisoryXactLockSql);
         lockBatchCmd.Parameters.AddWithValue("lockClassId", NpgsqlDbType.Integer, lockClassId);
         lockBatchCmd.Parameters.AddWithValue("lockObjId", NpgsqlDbType.Integer, lockObjId);
         batch.BatchCommands.Add(lockBatchCmd);

         var acquireBatchCmd = new NpgsqlBatchCommand(Sql.TryAcquireAtomicSql);
         AddResourceParams(acquireBatchCmd.Parameters, request.Resource);
         AddNowParam(acquireBatchCmd.Parameters);
         acquireBatchCmd.Parameters.AddWithValue("ttlTicks", NpgsqlDbType.Bigint, request.Ttl.Ticks);
         acquireBatchCmd.Parameters.AddWithValue("mode", NpgsqlDbType.Smallint, (short)request.Mode);
         acquireBatchCmd.Parameters.AddWithValue("maxConc", NpgsqlDbType.Integer, effectiveMax);
         acquireBatchCmd.Parameters.AddWithValue("leaseId", NpgsqlDbType.Text, request.LeaseId);
         acquireBatchCmd.Parameters.AddWithValue("ownerId", NpgsqlDbType.Text, request.OwnerId);
         acquireBatchCmd.Parameters.AddWithValue("meta", NpgsqlDbType.Text, (object?)request.Metadata ?? DBNull.Value);
         batch.BatchCommands.Add(acquireBatchCmd);

         batch.BatchCommands.Add(new NpgsqlBatchCommand("COMMIT;"));

         var granted = false;
         var tokenValue = 0UL;
         var activeHolders = 0;
         var acquiredTicks = 0L;
         var expiresTicks = 0L;

         await using (var reader = await batch.ExecuteReaderAsync(ct).ConfigureAwait(false))
         {
            await reader.NextResultAsync(ct).ConfigureAwait(false);

            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
               granted = reader.GetBoolean(0);
               tokenValue = unchecked((ulong)reader.GetInt64(1));
               activeHolders = reader.GetInt32(2);
               acquiredTicks = reader.GetInt64(3);
               expiresTicks = reader.GetInt64(4);
            }

            while (await reader.NextResultAsync(ct).ConfigureAwait(false))
            {
            }
         }

         if (!granted)
         {
            return new(LeaseError.AlreadyHeld(request.Resource));
         }

         return new(new LeaseGrant(
            request.Resource,
            request.Mode,
            request.OwnerId,
            request.LeaseId,
            new FencingToken(tokenValue),
            new DateTimeOffset(acquiredTicks, TimeSpan.Zero),
            new DateTimeOffset(expiresTicks, TimeSpan.Zero),
            activeHolders,
            effectiveMax));
      }
      catch (Exception ex) when (ex is not OperationCanceledException && ct.IsCancellationRequested)
      {
         throw new OperationCanceledException(ex.Message, ex, ct);
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"PostgreSQL lease acquire failed: {ex.Message}"));
      }
   }

   /// <inheritdoc />
   public async ValueTask<Result<DateTimeOffset, LeaseError>> RenewAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      TimeSpan ttl,
      CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      var ttlValidation = LeaseValidation.ValidateTtl(ttl);

      if (ttlValidation.Failed)
      {
         return new(ttlValidation.Error);
      }

      try
      {
         await EnsureInitializedIfEnabledAsync(ct).ConfigureAwait(false);

         await using var cmd = _dataSource.CreateCommand(Sql.RenewSql);
         AddResourceParams(cmd.Parameters, resource);
         AddNowParam(cmd.Parameters);
         cmd.Parameters.AddWithValue("leaseId", NpgsqlDbType.Text, leaseId);
         cmd.Parameters.AddWithValue("token", NpgsqlDbType.Bigint, unchecked((long)fencingToken.Value));
         cmd.Parameters.AddWithValue("ttlTicks", NpgsqlDbType.Bigint, ttl.Ticks);

         var scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);

         if (scalar is null || scalar is DBNull)
         {
            return new(LeaseError.LeaseLost(resource));
         }

         return new(new DateTimeOffset((long)scalar, TimeSpan.Zero));
      }
      catch (Exception ex) when (ex is not OperationCanceledException && ct.IsCancellationRequested)
      {
         throw new OperationCanceledException(ex.Message, ex, ct);
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"PostgreSQL lease renew failed: {ex.Message}"));
      }
   }

   /// <inheritdoc />
   public async ValueTask<VoidResult<LeaseError>> ReleaseAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      try
      {
         await EnsureInitializedIfEnabledAsync(ct).ConfigureAwait(false);

         await using var cmd = _dataSource.CreateCommand(Sql.ReleaseSql);
         AddResourceParams(cmd.Parameters, resource);
         AddNowParam(cmd.Parameters);
         cmd.Parameters.AddWithValue("leaseId", NpgsqlDbType.Text, leaseId);
         cmd.Parameters.AddWithValue("token", NpgsqlDbType.Bigint, unchecked((long)fencingToken.Value));

         var affected = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
         return affected == 0 ? new(LeaseError.LeaseLost(resource)) : new();
      }
      catch (Exception ex) when (ex is not OperationCanceledException && ct.IsCancellationRequested)
      {
         throw new OperationCanceledException(ex.Message, ex, ct);
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"PostgreSQL lease release failed: {ex.Message}"));
      }
   }

   /// <inheritdoc />
   public async ValueTask<Result<LeaseGrant, LeaseError>> UpgradeAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      TimeSpan ttl,
      CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      var ttlValidation = LeaseValidation.ValidateTtl(ttl);

      if (ttlValidation.Failed)
      {
         return new(ttlValidation.Error);
      }

      try
      {
         await EnsureInitializedIfEnabledAsync(ct).ConfigureAwait(false);

         var (lockClassId, lockObjId) = PostgreSqlLeaseSql.ComputeTransactionLockKey(Sql.SchemaName, Sql.TablePrefix, resource);

         await using var batch = _dataSource.CreateBatch();

         batch.BatchCommands.Add(new NpgsqlBatchCommand("BEGIN;"));

         var lockCmd = new NpgsqlBatchCommand(Sql.AdvisoryXactLockSql);
         lockCmd.Parameters.AddWithValue("lockClassId", NpgsqlDbType.Integer, lockClassId);
         lockCmd.Parameters.AddWithValue("lockObjId", NpgsqlDbType.Integer, lockObjId);
         batch.BatchCommands.Add(lockCmd);

         var upgradeCmd = new NpgsqlBatchCommand(Sql.UpgradeAtomicSql);
         AddResourceParams(upgradeCmd.Parameters, resource);
         AddNowParam(upgradeCmd.Parameters);
         upgradeCmd.Parameters.AddWithValue("leaseId", NpgsqlDbType.Text, leaseId);
         upgradeCmd.Parameters.AddWithValue("token", NpgsqlDbType.Bigint, unchecked((long)fencingToken.Value));
         upgradeCmd.Parameters.AddWithValue("ttlTicks", NpgsqlDbType.Bigint, ttl.Ticks);
         batch.BatchCommands.Add(upgradeCmd);

         batch.BatchCommands.Add(new NpgsqlBatchCommand("COMMIT;"));

         var status = 0;
         var ownerId = string.Empty;
         var acquiredTicks = 0L;
         var newToken = 0UL;
         var expiresTicks = 0L;

         await using (var reader = await batch.ExecuteReaderAsync(ct).ConfigureAwait(false))
         {
            await reader.NextResultAsync(ct).ConfigureAwait(false);

            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
               status = reader.GetInt32(0);
               ownerId = reader.GetString(1);
               acquiredTicks = reader.GetInt64(2);
               newToken = unchecked((ulong)reader.GetInt64(3));
               expiresTicks = reader.GetInt64(4);
            }

            while (await reader.NextResultAsync(ct).ConfigureAwait(false))
            {
            }
         }

         return status switch
         {
            0 => new(LeaseError.LeaseLost(resource)),
            1 => new(LeaseError.InvalidModeTransition("Only active Read leases can be upgraded to Exclusive.")),
            2 => new(LeaseError.UpgradeBlocked(resource)),
            _ => new(new LeaseGrant(
               resource,
               LeaseMode.Exclusive,
               ownerId,
               leaseId,
               new FencingToken(newToken),
               new DateTimeOffset(acquiredTicks, TimeSpan.Zero),
               new DateTimeOffset(expiresTicks, TimeSpan.Zero),
               1,
               1))
         };
      }
      catch (Exception ex) when (ex is not OperationCanceledException && ct.IsCancellationRequested)
      {
         throw new OperationCanceledException(ex.Message, ex, ct);
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"PostgreSQL lease upgrade failed: {ex.Message}"));
      }
   }

   /// <inheritdoc />
   public async ValueTask<Result<LeaseGrant, LeaseError>> DowngradeAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      TimeSpan ttl,
      CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      var ttlValidation = LeaseValidation.ValidateTtl(ttl);

      if (ttlValidation.Failed)
      {
         return new(ttlValidation.Error);
      }

      try
      {
         await EnsureInitializedIfEnabledAsync(ct).ConfigureAwait(false);

         var (lockClassId, lockObjId) = PostgreSqlLeaseSql.ComputeTransactionLockKey(Sql.SchemaName, Sql.TablePrefix, resource);

         await using var batch = _dataSource.CreateBatch();

         batch.BatchCommands.Add(new NpgsqlBatchCommand("BEGIN;"));

         var lockCmd = new NpgsqlBatchCommand(Sql.AdvisoryXactLockSql);
         lockCmd.Parameters.AddWithValue("lockClassId", NpgsqlDbType.Integer, lockClassId);
         lockCmd.Parameters.AddWithValue("lockObjId", NpgsqlDbType.Integer, lockObjId);
         batch.BatchCommands.Add(lockCmd);

         var downgradeCmd = new NpgsqlBatchCommand(Sql.DowngradeAtomicSql);
         AddResourceParams(downgradeCmd.Parameters, resource);
         AddNowParam(downgradeCmd.Parameters);
         downgradeCmd.Parameters.AddWithValue("leaseId", NpgsqlDbType.Text, leaseId);
         downgradeCmd.Parameters.AddWithValue("token", NpgsqlDbType.Bigint, unchecked((long)fencingToken.Value));
         downgradeCmd.Parameters.AddWithValue("ttlTicks", NpgsqlDbType.Bigint, ttl.Ticks);
         batch.BatchCommands.Add(downgradeCmd);

         batch.BatchCommands.Add(new NpgsqlBatchCommand("COMMIT;"));

         var status = 0;
         var ownerId = string.Empty;
         var acquiredTicks = 0L;
         var newToken = 0UL;
         var expiresTicks = 0L;

         await using (var reader = await batch.ExecuteReaderAsync(ct).ConfigureAwait(false))
         {
            await reader.NextResultAsync(ct).ConfigureAwait(false);

            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
               status = reader.GetInt32(0);
               ownerId = reader.GetString(1);
               acquiredTicks = reader.GetInt64(2);
               newToken = unchecked((ulong)reader.GetInt64(3));
               expiresTicks = reader.GetInt64(4);
            }

            while (await reader.NextResultAsync(ct).ConfigureAwait(false))
            {
            }
         }

         return status switch
         {
            0 => new(LeaseError.LeaseLost(resource)),
            1 => new(LeaseError.InvalidModeTransition("Only active Exclusive leases can be downgraded to Read.")),
            _ => new(new LeaseGrant(
               resource,
               LeaseMode.Read,
               ownerId,
               leaseId,
               new FencingToken(newToken),
               new DateTimeOffset(acquiredTicks, TimeSpan.Zero),
               new DateTimeOffset(expiresTicks, TimeSpan.Zero),
               1,
               1))
         };
      }
      catch (Exception ex) when (ex is not OperationCanceledException && ct.IsCancellationRequested)
      {
         throw new OperationCanceledException(ex.Message, ex, ct);
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"PostgreSQL lease downgrade failed: {ex.Message}"));
      }
   }

   /// <inheritdoc />
   public async ValueTask<Result<int, LeaseError>> ForceRevokeAsync(
      LeaseResource resource,
      string? leaseId = null,
      CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      try
      {
         await EnsureInitializedIfEnabledAsync(ct).ConfigureAwait(false);

         var sqlText = string.IsNullOrEmpty(leaseId) ? Sql.ForceRevokeAllSql : Sql.ForceRevokeSingleSql;
         await using var cmd = _dataSource.CreateCommand(sqlText);
         AddResourceParams(cmd.Parameters, resource);
         AddNowParam(cmd.Parameters);

         if (!string.IsNullOrEmpty(leaseId))
         {
            cmd.Parameters.AddWithValue("leaseId", NpgsqlDbType.Text, leaseId);
         }

         var deleted = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
         return new(deleted);
      }
      catch (Exception ex) when (ex is not OperationCanceledException && ct.IsCancellationRequested)
      {
         throw new OperationCanceledException(ex.Message, ex, ct);
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"PostgreSQL force revoke failed: {ex.Message}"));
      }
   }

   /// <inheritdoc />
   public async ValueTask<Result<IReadOnlyList<LeaseResource>, LeaseError>> RevokeByOwnerAsync(
      string ownerId,
      CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      var ownerValidation = LeaseValidation.ValidateOwnerId(ownerId);

      if (ownerValidation.Failed)
      {
         return new(ownerValidation.Error);
      }

      try
      {
         await EnsureInitializedIfEnabledAsync(ct).ConfigureAwait(false);

         var affected = new HashSet<LeaseResource>();
         await using var cmd = _dataSource.CreateCommand(Sql.RevokeByOwnerSql);
         cmd.Parameters.AddWithValue("ownerId", NpgsqlDbType.Text, ownerId);
         AddNowParam(cmd.Parameters);

         await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);

         while (await reader.ReadAsync(ct).ConfigureAwait(false))
         {
            affected.Add(new LeaseResource((LeaseResourceKind)reader.GetInt16(0), reader.GetString(1), reader.GetString(2)));
         }

         return new(new List<LeaseResource>(affected));
      }
      catch (Exception ex) when (ex is not OperationCanceledException && ct.IsCancellationRequested)
      {
         throw new OperationCanceledException(ex.Message, ex, ct);
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"PostgreSQL revoke by owner failed: {ex.Message}"));
      }
   }

   /// <inheritdoc />
   public async ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> InspectAsync(
      LeaseResource resource,
      CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      try
      {
         await EnsureInitializedIfEnabledAsync(ct).ConfigureAwait(false);

         var list = new List<LeaseSnapshot>();
         await using var cmd = _dataSource.CreateCommand(Sql.InspectSql);
         AddResourceParams(cmd.Parameters, resource);
         AddNowParam(cmd.Parameters);

         await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);

         while (await reader.ReadAsync(ct).ConfigureAwait(false))
         {
            list.Add(ReadSnapshot(reader));
         }

         return new(list);
      }
      catch (Exception ex) when (ex is not OperationCanceledException && ct.IsCancellationRequested)
      {
         throw new OperationCanceledException(ex.Message, ex, ct);
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"PostgreSQL inspect failed: {ex.Message}"));
      }
   }

   /// <inheritdoc />
   public async ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> ListActiveAsync(
      LeaseResourceKind? kindFilter = null,
      string? scopePrefix = null,
      CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      try
      {
         await EnsureInitializedIfEnabledAsync(ct).ConfigureAwait(false);

         var list = new List<LeaseSnapshot>();
         await using var cmd = _dataSource.CreateCommand(Sql.ListActiveSql);
         AddNowParam(cmd.Parameters);
         cmd.Parameters.AddWithValue("kind", NpgsqlDbType.Smallint, kindFilter.HasValue ? (short)kindFilter.Value : DBNull.Value);

         await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);

         while (await reader.ReadAsync(ct).ConfigureAwait(false))
         {
            var snap = ReadSnapshot(reader);

            if (!string.IsNullOrEmpty(scopePrefix) && !snap.Resource.Scope.StartsWith(scopePrefix, StringComparison.Ordinal))
            {
               continue;
            }

            list.Add(snap);
         }

         return new(list);
      }
      catch (Exception ex) when (ex is not OperationCanceledException && ct.IsCancellationRequested)
      {
         throw new OperationCanceledException(ex.Message, ex, ct);
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"PostgreSQL list active failed: {ex.Message}"));
      }
   }

   /// <inheritdoc />
   public async ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> ListByOwnerAsync(
      string ownerId,
      CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      var ownerValidation = LeaseValidation.ValidateOwnerId(ownerId);

      if (ownerValidation.Failed)
      {
         return new(ownerValidation.Error);
      }

      try
      {
         await EnsureInitializedIfEnabledAsync(ct).ConfigureAwait(false);

         var list = new List<LeaseSnapshot>();
         await using var cmd = _dataSource.CreateCommand(Sql.ListByOwnerSql);
         cmd.Parameters.AddWithValue("ownerId", NpgsqlDbType.Text, ownerId);
         AddNowParam(cmd.Parameters);

         await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);

         while (await reader.ReadAsync(ct).ConfigureAwait(false))
         {
            list.Add(ReadSnapshot(reader));
         }

         return new(list);
      }
      catch (Exception ex) when (ex is not OperationCanceledException && ct.IsCancellationRequested)
      {
         throw new OperationCanceledException(ex.Message, ex, ct);
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"PostgreSQL list by owner failed: {ex.Message}"));
      }
   }

   /// <inheritdoc />
   public async ValueTask<Result<int, LeaseError>> PurgeExpiredAsync(CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      try
      {
         await EnsureInitializedIfEnabledAsync(ct).ConfigureAwait(false);

         await using var cmd = _dataSource.CreateCommand(Sql.PurgeExpiredSql);
         AddNowParam(cmd.Parameters);

         var deleted = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
         return new(deleted);
      }
      catch (Exception ex) when (ex is not OperationCanceledException && ct.IsCancellationRequested)
      {
         throw new OperationCanceledException(ex.Message, ex, ct);
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"PostgreSQL purge failed: {ex.Message}"));
      }
   }

   /// <inheritdoc />
   public async ValueTask DisposeAsync()
   {
      if (Interlocked.Exchange(ref _disposed, 1) != 0)
      {
         return;
      }

      if (_ownsDataSource)
      {
         await _dataSource.DisposeAsync().ConfigureAwait(false);
      }
   }

   private ValueTask EnsureInitializedIfEnabledAsync(CancellationToken ct)
      => _options.AutoCreateSchema && !_initialized ? EnsureSchemaAsync(ct) : ValueTask.CompletedTask;

   private void AddNowParam(NpgsqlParameterCollection parameters)
      => parameters.AddWithValue(
         "now",
         NpgsqlDbType.Bigint,
         _options.UseClientClock ? _timeProvider.GetUtcNow().UtcTicks : DBNull.Value);

   private static void AddResourceParams(NpgsqlParameterCollection parameters, LeaseResource resource)
   {
      parameters.AddWithValue("kind", NpgsqlDbType.Smallint, (short)resource.Kind);
      parameters.AddWithValue("scope", NpgsqlDbType.Text, resource.Scope);
      parameters.AddWithValue("key", NpgsqlDbType.Text, resource.Key);
   }

   private static LeaseSnapshot ReadSnapshot(NpgsqlDataReader reader)
   {
      var resource = new LeaseResource((LeaseResourceKind)reader.GetInt16(0), reader.GetString(1), reader.GetString(2));
      return new LeaseSnapshot(
         resource,
         (LeaseMode)reader.GetInt16(5),
         reader.GetString(4),
         reader.GetString(3),
         new FencingToken(unchecked((ulong)reader.GetInt64(6))),
         new DateTimeOffset(reader.GetInt64(7), TimeSpan.Zero),
         new DateTimeOffset(reader.GetInt64(8), TimeSpan.Zero),
         reader.GetInt32(9),
         reader.IsDBNull(10) ? null : reader.GetString(10));
   }
}
