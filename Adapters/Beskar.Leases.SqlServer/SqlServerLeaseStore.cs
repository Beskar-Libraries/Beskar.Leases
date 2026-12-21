using System.Data;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Memory.Results;
using Microsoft.Data.SqlClient;

namespace Beskar.Leases.SqlServer;

/// <summary>
/// Cluster-ready SQL Server <see cref="ILeaseStore"/> using single-roundtrip atomic T-SQL batches
/// serialized per resource via fail-closed transaction-scoped <c>sp_getapplock</c>, authoritative
/// server UTC timestamps, SHA-256 clustered keys with binary collation, strictly monotonic fencing tokens,
/// reader-writer upgrade/downgrade, counting semaphores, and bulk owner revocation.
/// </summary>
public sealed class SqlServerLeaseStore : ILeaseStore
{
   private readonly SqlServerLeaseStoreOptions _options;
   private readonly TimeProvider _timeProvider;
   private readonly SemaphoreSlim _initGate = new(1, 1);
   private volatile bool _initialized;
   private int _disposed;

   /// <summary>Initializes a new <see cref="SqlServerLeaseStore"/>.</summary>
   public SqlServerLeaseStore(SqlServerLeaseStoreOptions options, TimeProvider? timeProvider = null)
   {
      ArgumentNullException.ThrowIfNull(options);

      var cloned = options.Clone();

      if (string.IsNullOrWhiteSpace(cloned.ConnectionString))
      {
         throw new ArgumentException("SQL Server ConnectionString must be provided.", nameof(options));
      }

      _options = cloned;
      _timeProvider = timeProvider ?? TimeProvider.System;
      Sql = new SqlServerLeaseSql(cloned.SchemaName, cloned.TablePrefix);
   }

   /// <summary>Gets the precompiled T-SQL statement catalog used by this store.</summary>
   public SqlServerLeaseSql Sql { get; }

   /// <summary>Creates the lease schema tables and indexes if they do not exist.</summary>
   public async ValueTask EnsureSchemaAsync(CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         throw new ObjectDisposedException(nameof(SqlServerLeaseStore));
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
            throw new ObjectDisposedException(nameof(SqlServerLeaseStore));
         }

         if (_initialized)
         {
            return;
         }

         await using var conn = new SqlConnection(_options.ConnectionString);
         await conn.OpenAsync(ct).ConfigureAwait(false);
         await using var cmd = new SqlCommand(Sql.CreateSchemaSql, conn);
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

         var effectiveMax = request.Mode == LeaseMode.Semaphore ? request.MaxConcurrency : 1;

         await using var conn = new SqlConnection(_options.ConnectionString);
         await conn.OpenAsync(ct).ConfigureAwait(false);

         await using var cmd = new SqlCommand(Sql.TryAcquireBatchSql, conn);
         cmd.Parameters.Add("@lockName", SqlDbType.NVarChar, 255).Value = BuildTransactionLockName(request.Resource);
         AddResourceParams(cmd, request.Resource);
         AddNowParam(cmd);
         cmd.Parameters.Add("@ttlTicks", SqlDbType.BigInt).Value = request.Ttl.Ticks;
         cmd.Parameters.Add("@mode", SqlDbType.TinyInt).Value = (byte)request.Mode;
         cmd.Parameters.Add("@maxConc", SqlDbType.Int).Value = effectiveMax;
         cmd.Parameters.Add("@leaseId", SqlDbType.NVarChar, 128).Value = request.LeaseId;
         cmd.Parameters.Add("@ownerId", SqlDbType.NVarChar, 128).Value = request.OwnerId;
         cmd.Parameters.Add("@meta", SqlDbType.NVarChar, 1024).Value = (object?)request.Metadata ?? DBNull.Value;

         await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);

         if (!await reader.ReadAsync(ct).ConfigureAwait(false) || !reader.GetBoolean(0))
         {
            return new(LeaseError.AlreadyHeld(request.Resource));
         }

         var tokenValue = unchecked((ulong)reader.GetInt64(1));
         var activeHolders = reader.GetInt32(2);
         var acquiredTicks = reader.GetInt64(3);
         var expiresTicks = reader.GetInt64(4);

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
         return new(LeaseError.StoreUnavailable($"SQL Server lease acquire failed: {ex.Message}"));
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

         await using var conn = new SqlConnection(_options.ConnectionString);
         await conn.OpenAsync(ct).ConfigureAwait(false);
         await using var cmd = new SqlCommand(Sql.RenewSql, conn);
         AddResourceParams(cmd, resource);
         AddNowParam(cmd);
         cmd.Parameters.Add("@ttlTicks", SqlDbType.BigInt).Value = ttl.Ticks;
         cmd.Parameters.Add("@leaseId", SqlDbType.NVarChar, 128).Value = leaseId;
         cmd.Parameters.Add("@token", SqlDbType.BigInt).Value = unchecked((long)fencingToken.Value);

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
         return new(LeaseError.StoreUnavailable($"SQL Server lease renew failed: {ex.Message}"));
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

         await using var conn = new SqlConnection(_options.ConnectionString);
         await conn.OpenAsync(ct).ConfigureAwait(false);
         await using var cmd = new SqlCommand(Sql.ReleaseSql, conn);
         AddResourceParams(cmd, resource);
         AddNowParam(cmd);
         cmd.Parameters.Add("@leaseId", SqlDbType.NVarChar, 128).Value = leaseId;
         cmd.Parameters.Add("@token", SqlDbType.BigInt).Value = unchecked((long)fencingToken.Value);

         var affected = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
         return affected == 0 ? new(LeaseError.LeaseLost(resource)) : new();
      }
      catch (Exception ex) when (ex is not OperationCanceledException && ct.IsCancellationRequested)
      {
         throw new OperationCanceledException(ex.Message, ex, ct);
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"SQL Server lease release failed: {ex.Message}"));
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

         await using var conn = new SqlConnection(_options.ConnectionString);
         await conn.OpenAsync(ct).ConfigureAwait(false);

         await using var cmd = new SqlCommand(Sql.UpgradeBatchSql, conn);
         cmd.Parameters.Add("@lockName", SqlDbType.NVarChar, 255).Value = BuildTransactionLockName(resource);
         AddResourceParams(cmd, resource);
         AddNowParam(cmd);
         cmd.Parameters.Add("@ttlTicks", SqlDbType.BigInt).Value = ttl.Ticks;
         cmd.Parameters.Add("@leaseId", SqlDbType.NVarChar, 128).Value = leaseId;
         cmd.Parameters.Add("@token", SqlDbType.BigInt).Value = unchecked((long)fencingToken.Value);

         await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);

         if (!await reader.ReadAsync(ct).ConfigureAwait(false))
         {
            return new(LeaseError.LeaseLost(resource));
         }

         var status = reader.GetInt32(0);
         var ownerId = reader.GetString(1);
         var acquiredTicks = reader.GetInt64(2);
         var newToken = unchecked((ulong)reader.GetInt64(3));
         var expiresTicks = reader.GetInt64(4);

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
         return new(LeaseError.StoreUnavailable($"SQL Server lease upgrade failed: {ex.Message}"));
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

         await using var conn = new SqlConnection(_options.ConnectionString);
         await conn.OpenAsync(ct).ConfigureAwait(false);

         await using var cmd = new SqlCommand(Sql.DowngradeBatchSql, conn);
         cmd.Parameters.Add("@lockName", SqlDbType.NVarChar, 255).Value = BuildTransactionLockName(resource);
         AddResourceParams(cmd, resource);
         AddNowParam(cmd);
         cmd.Parameters.Add("@ttlTicks", SqlDbType.BigInt).Value = ttl.Ticks;
         cmd.Parameters.Add("@leaseId", SqlDbType.NVarChar, 128).Value = leaseId;
         cmd.Parameters.Add("@token", SqlDbType.BigInt).Value = unchecked((long)fencingToken.Value);

         await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);

         if (!await reader.ReadAsync(ct).ConfigureAwait(false))
         {
            return new(LeaseError.LeaseLost(resource));
         }

         var status = reader.GetInt32(0);
         var ownerId = reader.GetString(1);
         var acquiredTicks = reader.GetInt64(2);
         var newToken = unchecked((ulong)reader.GetInt64(3));
         var expiresTicks = reader.GetInt64(4);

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
         return new(LeaseError.StoreUnavailable($"SQL Server lease downgrade failed: {ex.Message}"));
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
         await using var conn = new SqlConnection(_options.ConnectionString);
         await conn.OpenAsync(ct).ConfigureAwait(false);
         await using var cmd = new SqlCommand(sqlText, conn);
         AddResourceParams(cmd, resource);
         AddNowParam(cmd);

         if (!string.IsNullOrEmpty(leaseId))
         {
            cmd.Parameters.Add("@leaseId", SqlDbType.NVarChar, 128).Value = leaseId;
         }

         var removed = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
         return new(removed);
      }
      catch (Exception ex) when (ex is not OperationCanceledException && ct.IsCancellationRequested)
      {
         throw new OperationCanceledException(ex.Message, ex, ct);
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"SQL Server force revoke failed: {ex.Message}"));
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
         await using var conn = new SqlConnection(_options.ConnectionString);
         await conn.OpenAsync(ct).ConfigureAwait(false);
         await using var cmd = new SqlCommand(Sql.RevokeByOwnerSql, conn);
         cmd.Parameters.Add("@ownerId", SqlDbType.NVarChar, 128).Value = ownerId;
         AddNowParam(cmd);

         await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);

         while (await reader.ReadAsync(ct).ConfigureAwait(false))
         {
            affected.Add(new LeaseResource((LeaseResourceKind)reader.GetByte(0), reader.GetString(1), reader.GetString(2)));
         }

         return new(new List<LeaseResource>(affected));
      }
      catch (Exception ex) when (ex is not OperationCanceledException && ct.IsCancellationRequested)
      {
         throw new OperationCanceledException(ex.Message, ex, ct);
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"SQL Server revoke by owner failed: {ex.Message}"));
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
         await using var conn = new SqlConnection(_options.ConnectionString);
         await conn.OpenAsync(ct).ConfigureAwait(false);
         await using var cmd = new SqlCommand(Sql.InspectSql, conn);
         AddResourceParams(cmd, resource);
         AddNowParam(cmd);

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
         return new(LeaseError.StoreUnavailable($"SQL Server inspect failed: {ex.Message}"));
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
         await using var conn = new SqlConnection(_options.ConnectionString);
         await conn.OpenAsync(ct).ConfigureAwait(false);
         await using var cmd = new SqlCommand(Sql.ListActiveSql, conn);
         AddNowParam(cmd);
         cmd.Parameters.Add("@kind", SqlDbType.TinyInt).Value = kindFilter.HasValue ? (byte)kindFilter.Value : DBNull.Value;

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
         return new(LeaseError.StoreUnavailable($"SQL Server list active failed: {ex.Message}"));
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
         await using var conn = new SqlConnection(_options.ConnectionString);
         await conn.OpenAsync(ct).ConfigureAwait(false);
         await using var cmd = new SqlCommand(Sql.ListByOwnerSql, conn);
         cmd.Parameters.Add("@ownerId", SqlDbType.NVarChar, 128).Value = ownerId;
         AddNowParam(cmd);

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
         return new(LeaseError.StoreUnavailable($"SQL Server list by owner failed: {ex.Message}"));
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

         await using var conn = new SqlConnection(_options.ConnectionString);
         await conn.OpenAsync(ct).ConfigureAwait(false);
         await using var cmd = new SqlCommand(Sql.PurgeExpiredSql, conn);
         AddNowParam(cmd);

         var deleted = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
         return new(deleted);
      }
      catch (Exception ex) when (ex is not OperationCanceledException && ct.IsCancellationRequested)
      {
         throw new OperationCanceledException(ex.Message, ex, ct);
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"SQL Server purge failed: {ex.Message}"));
      }
   }

   /// <inheritdoc />
   public ValueTask DisposeAsync()
   {
      Interlocked.Exchange(ref _disposed, 1);
      return ValueTask.CompletedTask;
   }

   internal string BuildTransactionLockName(LeaseResource resource)
      => $"bsklse_tx:{Sql.SchemaName}:{Sql.TablePrefix}:{resource.ComputeSha256Hex()}";

   private ValueTask EnsureInitializedIfEnabledAsync(CancellationToken ct)
      => _options.AutoCreateSchema && !_initialized ? EnsureSchemaAsync(ct) : ValueTask.CompletedTask;

   private void AddNowParam(SqlCommand cmd)
      => cmd.Parameters.Add("@now", SqlDbType.BigInt).Value =
         _options.UseClientClock ? _timeProvider.GetUtcNow().UtcTicks : DBNull.Value;

   private static void AddResourceParams(SqlCommand cmd, LeaseResource resource)
   {
      cmd.Parameters.Add("@resourceHash", SqlDbType.Binary, 32).Value = resource.ComputeSha256();
      cmd.Parameters.Add("@kind", SqlDbType.TinyInt).Value = (byte)resource.Kind;
      cmd.Parameters.Add("@scope", SqlDbType.NVarChar, 256).Value = resource.Scope;
      cmd.Parameters.Add("@key", SqlDbType.NVarChar, 256).Value = resource.Key;
   }

   private static LeaseSnapshot ReadSnapshot(SqlDataReader reader)
   {
      var resource = new LeaseResource((LeaseResourceKind)reader.GetByte(0), reader.GetString(1), reader.GetString(2));
      return new LeaseSnapshot(
         resource,
         (LeaseMode)reader.GetByte(5),
         reader.GetString(4),
         reader.GetString(3),
         new FencingToken(unchecked((ulong)reader.GetInt64(6))),
         new DateTimeOffset(reader.GetInt64(7), TimeSpan.Zero),
         new DateTimeOffset(reader.GetInt64(8), TimeSpan.Zero),
         reader.GetInt32(9),
         reader.IsDBNull(10) ? null : reader.GetString(10));
   }
}
