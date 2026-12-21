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
/// single-roundtrip pipelined <see cref="NpgsqlBatch"/> atomic CTEs, strictly monotonic fencing tokens,
/// reader-writer upgrade/downgrade, counting semaphores, owner bulk-revocation, and optional <c>UNLOGGED</c> tables.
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

      if (options.DataSource is not null)
      {
         _dataSource = options.DataSource;
         _ownsDataSource = false;
      }
      else if (!string.IsNullOrWhiteSpace(options.ConnectionString))
      {
         _dataSource = NpgsqlDataSource.Create(options.ConnectionString);
         _ownsDataSource = true;
      }
      else
      {
         throw new ArgumentException("Either DataSource or ConnectionString must be provided.", nameof(options));
      }

      _options = options;
      _timeProvider = timeProvider ?? TimeProvider.System;
      Sql = new PostgreSqlLeaseSql(options.SchemaName, options.TablePrefix, options.UseUnloggedTables);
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
         if (_initialized)
         {
            return;
         }

         await using var cmd = _dataSource.CreateCommand(Sql.CreateSchemaSql);
         await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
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

         var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
         var expiresTicks = AddTicksSaturating(nowTicks, request.Ttl.Ticks);
         var effectiveMax = request.Mode == LeaseMode.Semaphore ? request.MaxConcurrency : 1;
         var lockKey = unchecked((long)request.Resource.ComputeHash64());

         await using var batch = _dataSource.CreateBatch();

         batch.BatchCommands.Add(new NpgsqlBatchCommand("BEGIN;"));

         var lockBatchCmd = new NpgsqlBatchCommand(Sql.AdvisoryXactLockSql);
         lockBatchCmd.Parameters.AddWithValue("lockKey", NpgsqlDbType.Bigint, lockKey);
         batch.BatchCommands.Add(lockBatchCmd);

         var acquireBatchCmd = new NpgsqlBatchCommand(Sql.TryAcquireAtomicSql);
         AddResourceParams(acquireBatchCmd.Parameters, request.Resource);
         acquireBatchCmd.Parameters.AddWithValue("now", NpgsqlDbType.Bigint, nowTicks);
         acquireBatchCmd.Parameters.AddWithValue("mode", NpgsqlDbType.Smallint, (short)request.Mode);
         acquireBatchCmd.Parameters.AddWithValue("maxConc", NpgsqlDbType.Integer, effectiveMax);
         acquireBatchCmd.Parameters.AddWithValue("leaseId", NpgsqlDbType.Text, request.LeaseId);
         acquireBatchCmd.Parameters.AddWithValue("ownerId", NpgsqlDbType.Text, request.OwnerId);
         acquireBatchCmd.Parameters.AddWithValue("acquired", NpgsqlDbType.Bigint, nowTicks);
         acquireBatchCmd.Parameters.AddWithValue("expires", NpgsqlDbType.Bigint, expiresTicks);
         acquireBatchCmd.Parameters.AddWithValue("meta", NpgsqlDbType.Text, (object?)request.Metadata ?? DBNull.Value);
         batch.BatchCommands.Add(acquireBatchCmd);

         batch.BatchCommands.Add(new NpgsqlBatchCommand("COMMIT;"));

         var granted = false;
         var tokenValue = 0UL;
         var activeHolders = 0;

         await using (var reader = await batch.ExecuteReaderAsync(ct).ConfigureAwait(false))
         {
            await reader.NextResultAsync(ct).ConfigureAwait(false);

            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
               granted = reader.GetBoolean(0);
               tokenValue = unchecked((ulong)reader.GetInt64(1));
               activeHolders = reader.GetInt32(2);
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
            new DateTimeOffset(nowTicks, TimeSpan.Zero),
            new DateTimeOffset(expiresTicks, TimeSpan.Zero),
            activeHolders,
            effectiveMax));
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

         var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
         var newExpires = AddTicksSaturating(nowTicks, ttl.Ticks);

         await using var cmd = _dataSource.CreateCommand(Sql.RenewSql);
         AddResourceParams(cmd.Parameters, resource);
         cmd.Parameters.AddWithValue("leaseId", NpgsqlDbType.Text, leaseId);
         cmd.Parameters.AddWithValue("token", NpgsqlDbType.Bigint, unchecked((long)fencingToken.Value));
         cmd.Parameters.AddWithValue("now", NpgsqlDbType.Bigint, nowTicks);
         cmd.Parameters.AddWithValue("newExpires", NpgsqlDbType.Bigint, newExpires);

         var affected = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
         return affected == 0
            ? new(LeaseError.LeaseLost(resource))
            : new(new DateTimeOffset(newExpires, TimeSpan.Zero));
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
         cmd.Parameters.AddWithValue("leaseId", NpgsqlDbType.Text, leaseId);
         cmd.Parameters.AddWithValue("token", NpgsqlDbType.Bigint, unchecked((long)fencingToken.Value));

         var affected = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
         return affected == 0 ? new(LeaseError.LeaseLost(resource)) : new();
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

         var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
         var newExpires = AddTicksSaturating(nowTicks, ttl.Ticks);
         var lockKey = unchecked((long)resource.ComputeHash64());

         await using var batch = _dataSource.CreateBatch();

         batch.BatchCommands.Add(new NpgsqlBatchCommand("BEGIN;"));

         var lockCmd = new NpgsqlBatchCommand(Sql.AdvisoryXactLockSql);
         lockCmd.Parameters.AddWithValue("lockKey", NpgsqlDbType.Bigint, lockKey);
         batch.BatchCommands.Add(lockCmd);

         var upgradeCmd = new NpgsqlBatchCommand(Sql.UpgradeAtomicSql);
         AddResourceParams(upgradeCmd.Parameters, resource);
         upgradeCmd.Parameters.AddWithValue("now", NpgsqlDbType.Bigint, nowTicks);
         upgradeCmd.Parameters.AddWithValue("leaseId", NpgsqlDbType.Text, leaseId);
         upgradeCmd.Parameters.AddWithValue("token", NpgsqlDbType.Bigint, unchecked((long)fencingToken.Value));
         upgradeCmd.Parameters.AddWithValue("newExpires", NpgsqlDbType.Bigint, newExpires);
         batch.BatchCommands.Add(upgradeCmd);

         batch.BatchCommands.Add(new NpgsqlBatchCommand("COMMIT;"));

         var status = 0;
         var ownerId = string.Empty;
         var acquiredTicks = 0L;
         var newToken = 0UL;

         await using (var reader = await batch.ExecuteReaderAsync(ct).ConfigureAwait(false))
         {
            await reader.NextResultAsync(ct).ConfigureAwait(false);

            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
               status = reader.GetInt32(0);
               ownerId = reader.GetString(1);
               acquiredTicks = reader.GetInt64(2);
               newToken = unchecked((ulong)reader.GetInt64(3));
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
               new DateTimeOffset(newExpires, TimeSpan.Zero),
               1,
               1))
         };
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

         var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
         var newExpires = AddTicksSaturating(nowTicks, ttl.Ticks);
         var lockKey = unchecked((long)resource.ComputeHash64());

         await using var batch = _dataSource.CreateBatch();

         batch.BatchCommands.Add(new NpgsqlBatchCommand("BEGIN;"));

         var lockCmd = new NpgsqlBatchCommand(Sql.AdvisoryXactLockSql);
         lockCmd.Parameters.AddWithValue("lockKey", NpgsqlDbType.Bigint, lockKey);
         batch.BatchCommands.Add(lockCmd);

         var downgradeCmd = new NpgsqlBatchCommand(Sql.DowngradeAtomicSql);
         AddResourceParams(downgradeCmd.Parameters, resource);
         downgradeCmd.Parameters.AddWithValue("now", NpgsqlDbType.Bigint, nowTicks);
         downgradeCmd.Parameters.AddWithValue("leaseId", NpgsqlDbType.Text, leaseId);
         downgradeCmd.Parameters.AddWithValue("token", NpgsqlDbType.Bigint, unchecked((long)fencingToken.Value));
         downgradeCmd.Parameters.AddWithValue("newExpires", NpgsqlDbType.Bigint, newExpires);
         batch.BatchCommands.Add(downgradeCmd);

         batch.BatchCommands.Add(new NpgsqlBatchCommand("COMMIT;"));

         var status = 0;
         var ownerId = string.Empty;
         var acquiredTicks = 0L;
         var newToken = 0UL;

         await using (var reader = await batch.ExecuteReaderAsync(ct).ConfigureAwait(false))
         {
            await reader.NextResultAsync(ct).ConfigureAwait(false);

            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
               status = reader.GetInt32(0);
               ownerId = reader.GetString(1);
               acquiredTicks = reader.GetInt64(2);
               newToken = unchecked((ulong)reader.GetInt64(3));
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
               new DateTimeOffset(newExpires, TimeSpan.Zero),
               1,
               1))
         };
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

         if (!string.IsNullOrEmpty(leaseId))
         {
            cmd.Parameters.AddWithValue("leaseId", NpgsqlDbType.Text, leaseId);
         }

         var deleted = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
         return new(deleted);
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

         await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);

         while (await reader.ReadAsync(ct).ConfigureAwait(false))
         {
            affected.Add(new LeaseResource((LeaseResourceKind)reader.GetInt16(0), reader.GetString(1), reader.GetString(2)));
         }

         return new(new List<LeaseResource>(affected));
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
         cmd.Parameters.AddWithValue("now", NpgsqlDbType.Bigint, _timeProvider.GetUtcNow().UtcTicks);

         await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);

         while (await reader.ReadAsync(ct).ConfigureAwait(false))
         {
            list.Add(ReadSnapshot(reader));
         }

         return new(list);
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
         cmd.Parameters.AddWithValue("now", NpgsqlDbType.Bigint, _timeProvider.GetUtcNow().UtcTicks);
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
         cmd.Parameters.AddWithValue("now", NpgsqlDbType.Bigint, _timeProvider.GetUtcNow().UtcTicks);

         await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);

         while (await reader.ReadAsync(ct).ConfigureAwait(false))
         {
            list.Add(ReadSnapshot(reader));
         }

         return new(list);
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
         cmd.Parameters.AddWithValue("now", NpgsqlDbType.Bigint, _timeProvider.GetUtcNow().UtcTicks);

         var deleted = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
         return new(deleted);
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

      _initGate.Dispose();
   }

   private ValueTask EnsureInitializedIfEnabledAsync(CancellationToken ct)
      => _options.AutoCreateSchema && !_initialized ? EnsureSchemaAsync(ct) : ValueTask.CompletedTask;

   private static long AddTicksSaturating(long nowTicks, long deltaTicks)
   {
      var maxTicks = DateTimeOffset.MaxValue.UtcTicks;
      return deltaTicks >= maxTicks - nowTicks ? maxTicks : nowTicks + deltaTicks;
   }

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
