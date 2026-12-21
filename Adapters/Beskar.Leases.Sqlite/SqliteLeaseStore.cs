using System.Data;
using System.Globalization;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Memory.Results;
using Microsoft.Data.Sqlite;

namespace Beskar.Leases.Sqlite;

/// <summary>
/// Single-binary WAL-mode SQLite <see cref="ILeaseStore"/> using <c>WITHOUT ROWID</c> tables and
/// <c>BEGIN IMMEDIATE</c> write transactions for multi-connection safety, exclusive/RW/semaphore locks,
/// atomic upgrade/downgrade, bulk owner eviction, and crash-persistent monotonic fencing tokens.
/// </summary>
public sealed class SqliteLeaseStore : ILeaseStore
{
   private readonly SqliteLeaseStoreOptions _options;
   private readonly TimeProvider _timeProvider;
   private readonly SemaphoreSlim _gate = new(1, 1);

   private SqliteConnection? _connection;
   private bool _initialized;
   private bool _schemaEnsured;
   private int _disposed;

   /// <summary>Initializes a new <see cref="SqliteLeaseStore"/>.</summary>
   public SqliteLeaseStore(SqliteLeaseStoreOptions options, TimeProvider? timeProvider = null)
   {
      ArgumentNullException.ThrowIfNull(options);
      ArgumentException.ThrowIfNullOrWhiteSpace(options.ConnectionString);

      _options = options.Clone();
      _timeProvider = timeProvider ?? TimeProvider.System;
      Sql = new SqliteLeaseSql(_options.TablePrefix);
   }

   /// <summary>Gets the precompiled SQL statement catalog used by this store.</summary>
   public SqliteLeaseSql Sql { get; }

   /// <summary>Initializes the SQLite connection, pragmas, and lease tables if not already initialized.</summary>
   public async ValueTask EnsureSchemaAsync(CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         throw new ObjectDisposedException(nameof(SqliteLeaseStore));
      }

      await _gate.WaitAsync(ct).ConfigureAwait(false);

      try
      {
         await EnsureInitializedLockedAsync(forceCreateSchema: true, ct).ConfigureAwait(false);
      }
      finally
      {
         _gate.Release();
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

      await _gate.WaitAsync(ct).ConfigureAwait(false);

      try
      {
         if (Volatile.Read(ref _disposed) != 0)
         {
            return new(LeaseError.StoreDisposed());
         }

         var conn = await EnsureInitializedLockedAsync(forceCreateSchema: false, ct).ConfigureAwait(false);
         var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
         var expiresTicks = AddTicksSaturating(nowTicks, request.Ttl.Ticks);
         var effectiveMax = request.Mode == LeaseMode.Semaphore ? request.MaxConcurrency : 1;

         await using var tx = conn.BeginTransaction(IsolationLevel.Serializable, deferred: false);
         var committed = false;

         try
         {
            await using (var pruneCmd = conn.CreateCommand())
            {
               pruneCmd.Transaction = tx;
               pruneCmd.CommandText = Sql.PruneResourceExpiredSql;
               AddResourceParams(pruneCmd, request.Resource);
               pruneCmd.Parameters.AddWithValue("@now", nowTicks);
               await pruneCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            var activeCount = 0;
            LeaseMode activeMode = 0;
            var activeMaxConcurrency = effectiveMax;
            var duplicateLeaseId = false;

            await using (var checkCmd = conn.CreateCommand())
            {
               checkCmd.Transaction = tx;
               checkCmd.CommandText = Sql.SelectActiveModesSql;
               AddResourceParams(checkCmd, request.Resource);

               await using var reader = await checkCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);

               while (await reader.ReadAsync(ct).ConfigureAwait(false))
               {
                  var rowMode = (LeaseMode)reader.GetByte(0);
                  var rowMax = reader.GetInt32(1);
                  var rowLeaseId = reader.GetString(2);

                  if (activeCount == 0)
                  {
                     activeMode = rowMode;
                  }

                  if (rowMax < activeMaxConcurrency)
                  {
                     activeMaxConcurrency = rowMax;
                  }

                  if (string.Equals(rowLeaseId, request.LeaseId, StringComparison.Ordinal))
                  {
                     duplicateLeaseId = true;
                  }

                  activeCount++;
               }
            }

            var compatible = !duplicateLeaseId
               && (activeCount == 0
                  || (request.Mode == LeaseMode.Read && activeMode == LeaseMode.Read)
                  || (request.Mode == LeaseMode.Semaphore && activeMode == LeaseMode.Semaphore && activeCount < activeMaxConcurrency));

            if (!compatible)
            {
               await tx.CommitAsync(ct).ConfigureAwait(false);
               committed = true;
               return new(LeaseError.AlreadyHeld(request.Resource));
            }

            ulong nextToken;

            await using (var fenceCmd = conn.CreateCommand())
            {
               fenceCmd.Transaction = tx;
               fenceCmd.CommandText = Sql.IncrementFenceSql;
               AddResourceParams(fenceCmd, request.Resource);
               var scalar = await fenceCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
               nextToken = unchecked((ulong)Convert.ToInt64(scalar, CultureInfo.InvariantCulture));
            }

            await using (var insertCmd = conn.CreateCommand())
            {
               insertCmd.Transaction = tx;
               insertCmd.CommandText = Sql.InsertHolderSql;
               AddResourceParams(insertCmd, request.Resource);
               insertCmd.Parameters.AddWithValue("@leaseId", request.LeaseId);
               insertCmd.Parameters.AddWithValue("@ownerId", request.OwnerId);
               insertCmd.Parameters.AddWithValue("@mode", (int)request.Mode);
               insertCmd.Parameters.AddWithValue("@token", unchecked((long)nextToken));
               insertCmd.Parameters.AddWithValue("@acquired", nowTicks);
               insertCmd.Parameters.AddWithValue("@expires", expiresTicks);
               insertCmd.Parameters.AddWithValue("@maxConc", effectiveMax);
               insertCmd.Parameters.AddWithValue("@meta", (object?)request.Metadata ?? DBNull.Value);

               await insertCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            committed = true;

            return new(new LeaseGrant(
               request.Resource,
               request.Mode,
               request.OwnerId,
               request.LeaseId,
               new FencingToken(nextToken),
               new DateTimeOffset(nowTicks, TimeSpan.Zero),
               new DateTimeOffset(expiresTicks, TimeSpan.Zero),
               activeCount + 1,
               effectiveMax));
         }
         catch (Exception ex) when (ex is not OperationCanceledException)
         {
            await TryRollbackLockedAsync(tx, committed).ConfigureAwait(false);
            ResetConnectionIfClosedLocked();
            return new(LeaseError.StoreUnavailable($"SQLite lease acquire failed: {ex.Message}"));
         }
      }
      finally
      {
         _gate.Release();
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

      await _gate.WaitAsync(ct).ConfigureAwait(false);

      try
      {
         if (Volatile.Read(ref _disposed) != 0)
         {
            return new(LeaseError.StoreDisposed());
         }

         var conn = await EnsureInitializedLockedAsync(forceCreateSchema: false, ct).ConfigureAwait(false);
         var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
         var newExpires = AddTicksSaturating(nowTicks, ttl.Ticks);

         await using var cmd = conn.CreateCommand();
         cmd.CommandText = Sql.RenewSql;
         AddResourceParams(cmd, resource);
         cmd.Parameters.AddWithValue("@leaseId", leaseId);
         cmd.Parameters.AddWithValue("@token", unchecked((long)fencingToken.Value));
         cmd.Parameters.AddWithValue("@now", nowTicks);
         cmd.Parameters.AddWithValue("@newExpires", newExpires);

         var affected = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
         return affected == 0
            ? new(LeaseError.LeaseLost(resource))
            : new(new DateTimeOffset(newExpires, TimeSpan.Zero));
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"SQLite lease renew failed: {ex.Message}"));
      }
      finally
      {
         _gate.Release();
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

      await _gate.WaitAsync(ct).ConfigureAwait(false);

      try
      {
         if (Volatile.Read(ref _disposed) != 0)
         {
            return new(LeaseError.StoreDisposed());
         }

         var conn = await EnsureInitializedLockedAsync(forceCreateSchema: false, ct).ConfigureAwait(false);
         var nowTicks = _timeProvider.GetUtcNow().UtcTicks;

         await using var cmd = conn.CreateCommand();
         cmd.CommandText = Sql.ReleaseSql;
         AddResourceParams(cmd, resource);
         cmd.Parameters.AddWithValue("@leaseId", leaseId);
         cmd.Parameters.AddWithValue("@token", unchecked((long)fencingToken.Value));
         cmd.Parameters.AddWithValue("@now", nowTicks);

         var affected = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
         return affected == 0 ? new(LeaseError.LeaseLost(resource)) : new();
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         ResetConnectionIfClosedLocked();
         return new(LeaseError.StoreUnavailable($"SQLite lease release failed: {ex.Message}"));
      }
      finally
      {
         _gate.Release();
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

      await _gate.WaitAsync(ct).ConfigureAwait(false);

      try
      {
         if (Volatile.Read(ref _disposed) != 0)
         {
            return new(LeaseError.StoreDisposed());
         }

         var conn = await EnsureInitializedLockedAsync(forceCreateSchema: false, ct).ConfigureAwait(false);
         var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
         var newExpires = AddTicksSaturating(nowTicks, ttl.Ticks);

         await using var tx = conn.BeginTransaction(IsolationLevel.Serializable, deferred: false);
         var committed = false;

         try
         {
            await using (var pruneCmd = conn.CreateCommand())
            {
               pruneCmd.Transaction = tx;
               pruneCmd.CommandText = Sql.PruneResourceExpiredSql;
               AddResourceParams(pruneCmd, resource);
               pruneCmd.Parameters.AddWithValue("@now", nowTicks);
               await pruneCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            var totalCount = 0;
            var found = false;
            LeaseMode holderMode = 0;
            var ownerId = string.Empty;
            var acquiredTicks = 0L;

            await using (var queryCmd = conn.CreateCommand())
            {
               queryCmd.Transaction = tx;
               queryCmd.CommandText = Sql.SelectHoldersForUpgradeSql;
               AddResourceParams(queryCmd, resource);

               await using var reader = await queryCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);

               while (await reader.ReadAsync(ct).ConfigureAwait(false))
               {
                  totalCount++;

                  if (string.Equals(reader.GetString(0), leaseId, StringComparison.Ordinal)
                     && unchecked((ulong)reader.GetInt64(3)) == fencingToken.Value)
                  {
                     found = true;
                     ownerId = reader.GetString(1);
                     holderMode = (LeaseMode)reader.GetByte(2);
                     acquiredTicks = reader.GetInt64(4);
                  }
               }
            }

            if (!found)
            {
               await tx.CommitAsync(ct).ConfigureAwait(false);
               committed = true;
               return new(LeaseError.LeaseLost(resource));
            }

            if (holderMode != LeaseMode.Read)
            {
               await tx.CommitAsync(ct).ConfigureAwait(false);
               committed = true;
               return new(LeaseError.InvalidModeTransition("Only active Read leases can be upgraded to Exclusive."));
            }

            if (totalCount > 1)
            {
               await tx.CommitAsync(ct).ConfigureAwait(false);
               committed = true;
               return new(LeaseError.UpgradeBlocked(resource));
            }

            ulong nextToken;

            await using (var fenceCmd = conn.CreateCommand())
            {
               fenceCmd.Transaction = tx;
               fenceCmd.CommandText = Sql.IncrementFenceSql;
               AddResourceParams(fenceCmd, resource);
               var scalar = await fenceCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
               nextToken = unchecked((ulong)Convert.ToInt64(scalar, CultureInfo.InvariantCulture));
            }

            await using (var updateCmd = conn.CreateCommand())
            {
               updateCmd.Transaction = tx;
               updateCmd.CommandText = Sql.UpdateHolderModeSql;
               AddResourceParams(updateCmd, resource);
               updateCmd.Parameters.AddWithValue("@leaseId", leaseId);
               updateCmd.Parameters.AddWithValue("@newMode", (int)LeaseMode.Exclusive);
               updateCmd.Parameters.AddWithValue("@newToken", unchecked((long)nextToken));
               updateCmd.Parameters.AddWithValue("@newExpires", newExpires);
               await updateCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            committed = true;

            return new(new LeaseGrant(
               resource,
               LeaseMode.Exclusive,
               ownerId,
               leaseId,
               new FencingToken(nextToken),
               new DateTimeOffset(acquiredTicks, TimeSpan.Zero),
               new DateTimeOffset(newExpires, TimeSpan.Zero),
               1,
               1));
         }
         catch (Exception ex) when (ex is not OperationCanceledException)
         {
            await TryRollbackLockedAsync(tx, committed).ConfigureAwait(false);
            ResetConnectionIfClosedLocked();
            return new(LeaseError.StoreUnavailable($"SQLite lease upgrade failed: {ex.Message}"));
         }
      }
      finally
      {
         _gate.Release();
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

      await _gate.WaitAsync(ct).ConfigureAwait(false);

      try
      {
         if (Volatile.Read(ref _disposed) != 0)
         {
            return new(LeaseError.StoreDisposed());
         }

         var conn = await EnsureInitializedLockedAsync(forceCreateSchema: false, ct).ConfigureAwait(false);
         var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
         var newExpires = AddTicksSaturating(nowTicks, ttl.Ticks);

         await using var tx = conn.BeginTransaction(IsolationLevel.Serializable, deferred: false);
         var committed = false;

         try
         {
            await using (var pruneCmd = conn.CreateCommand())
            {
               pruneCmd.Transaction = tx;
               pruneCmd.CommandText = Sql.PruneResourceExpiredSql;
               AddResourceParams(pruneCmd, resource);
               pruneCmd.Parameters.AddWithValue("@now", nowTicks);
               await pruneCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            var found = false;
            LeaseMode holderMode = 0;
            var ownerId = string.Empty;
            var acquiredTicks = 0L;

            await using (var queryCmd = conn.CreateCommand())
            {
               queryCmd.Transaction = tx;
               queryCmd.CommandText = Sql.SelectHolderForDowngradeSql;
               AddResourceParams(queryCmd, resource);
               queryCmd.Parameters.AddWithValue("@leaseId", leaseId);
               queryCmd.Parameters.AddWithValue("@token", unchecked((long)fencingToken.Value));

               await using var reader = await queryCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);

               if (await reader.ReadAsync(ct).ConfigureAwait(false))
               {
                  found = true;
                  ownerId = reader.GetString(0);
                  holderMode = (LeaseMode)reader.GetByte(1);
                  acquiredTicks = reader.GetInt64(2);
               }
            }

            if (!found)
            {
               await tx.CommitAsync(ct).ConfigureAwait(false);
               committed = true;
               return new(LeaseError.LeaseLost(resource));
            }

            if (holderMode != LeaseMode.Exclusive)
            {
               await tx.CommitAsync(ct).ConfigureAwait(false);
               committed = true;
               return new(LeaseError.InvalidModeTransition("Only active Exclusive leases can be downgraded to Read."));
            }

            ulong nextToken;

            await using (var fenceCmd = conn.CreateCommand())
            {
               fenceCmd.Transaction = tx;
               fenceCmd.CommandText = Sql.IncrementFenceSql;
               AddResourceParams(fenceCmd, resource);
               var scalar = await fenceCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
               nextToken = unchecked((ulong)Convert.ToInt64(scalar, CultureInfo.InvariantCulture));
            }

            await using (var updateCmd = conn.CreateCommand())
            {
               updateCmd.Transaction = tx;
               updateCmd.CommandText = Sql.UpdateHolderModeSql;
               AddResourceParams(updateCmd, resource);
               updateCmd.Parameters.AddWithValue("@leaseId", leaseId);
               updateCmd.Parameters.AddWithValue("@newMode", (int)LeaseMode.Read);
               updateCmd.Parameters.AddWithValue("@newToken", unchecked((long)nextToken));
               updateCmd.Parameters.AddWithValue("@newExpires", newExpires);
               await updateCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            committed = true;

            return new(new LeaseGrant(
               resource,
               LeaseMode.Read,
               ownerId,
               leaseId,
               new FencingToken(nextToken),
               new DateTimeOffset(acquiredTicks, TimeSpan.Zero),
               new DateTimeOffset(newExpires, TimeSpan.Zero),
               1,
               1));
         }
         catch (Exception ex) when (ex is not OperationCanceledException)
         {
            await TryRollbackLockedAsync(tx, committed).ConfigureAwait(false);
            ResetConnectionIfClosedLocked();
            return new(LeaseError.StoreUnavailable($"SQLite lease downgrade failed: {ex.Message}"));
         }
      }
      finally
      {
         _gate.Release();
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

      await _gate.WaitAsync(ct).ConfigureAwait(false);

      try
      {
         if (Volatile.Read(ref _disposed) != 0)
         {
            return new(LeaseError.StoreDisposed());
         }

         var conn = await EnsureInitializedLockedAsync(forceCreateSchema: false, ct).ConfigureAwait(false);
         var nowTicks = _timeProvider.GetUtcNow().UtcTicks;

         await using var cmd = conn.CreateCommand();
         cmd.CommandText = string.IsNullOrEmpty(leaseId) ? Sql.ForceRevokeAllSql : Sql.ForceRevokeSingleSql;
         AddResourceParams(cmd, resource);
         cmd.Parameters.AddWithValue("@now", nowTicks);

         if (!string.IsNullOrEmpty(leaseId))
         {
            cmd.Parameters.AddWithValue("@leaseId", leaseId);
         }

         var removed = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
         return new(removed);
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         ResetConnectionIfClosedLocked();
         return new(LeaseError.StoreUnavailable($"SQLite force revoke failed: {ex.Message}"));
      }
      finally
      {
         _gate.Release();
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

      await _gate.WaitAsync(ct).ConfigureAwait(false);

      try
      {
         if (Volatile.Read(ref _disposed) != 0)
         {
            return new(LeaseError.StoreDisposed());
         }

         var conn = await EnsureInitializedLockedAsync(forceCreateSchema: false, ct).ConfigureAwait(false);
         var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
         var affected = new HashSet<LeaseResource>();

         await using var tx = conn.BeginTransaction(IsolationLevel.Serializable, deferred: false);
         var committed = false;

         try
         {
            await using (var cmd = conn.CreateCommand())
            {
               cmd.Transaction = tx;
               cmd.CommandText = Sql.RevokeByOwnerSql;
               cmd.Parameters.AddWithValue("@ownerId", ownerId);
               cmd.Parameters.AddWithValue("@now", nowTicks);

               await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);

               while (await reader.ReadAsync(ct).ConfigureAwait(false))
               {
                  affected.Add(new LeaseResource((LeaseResourceKind)reader.GetByte(0), reader.GetString(1), reader.GetString(2)));
               }
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            committed = true;
            return new(new List<LeaseResource>(affected));
         }
         catch (Exception ex) when (ex is not OperationCanceledException)
         {
            await TryRollbackLockedAsync(tx, committed).ConfigureAwait(false);
            ResetConnectionIfClosedLocked();
            return new(LeaseError.StoreUnavailable($"SQLite revoke by owner failed: {ex.Message}"));
         }
      }
      finally
      {
         _gate.Release();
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

      await _gate.WaitAsync(ct).ConfigureAwait(false);

      try
      {
         if (Volatile.Read(ref _disposed) != 0)
         {
            return new(LeaseError.StoreDisposed());
         }

         var conn = await EnsureInitializedLockedAsync(forceCreateSchema: false, ct).ConfigureAwait(false);
         var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
         var list = new List<LeaseSnapshot>();

         await using var cmd = conn.CreateCommand();
         cmd.CommandText = Sql.InspectSql;
         AddResourceParams(cmd, resource);
         cmd.Parameters.AddWithValue("@now", nowTicks);

         await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);

         while (await reader.ReadAsync(ct).ConfigureAwait(false))
         {
            list.Add(ReadSnapshot(reader));
         }

         return new(list);
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"SQLite inspect failed: {ex.Message}"));
      }
      finally
      {
         _gate.Release();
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

      await _gate.WaitAsync(ct).ConfigureAwait(false);

      try
      {
         if (Volatile.Read(ref _disposed) != 0)
         {
            return new(LeaseError.StoreDisposed());
         }

         var conn = await EnsureInitializedLockedAsync(forceCreateSchema: false, ct).ConfigureAwait(false);
         var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
         var list = new List<LeaseSnapshot>();

         await using var cmd = conn.CreateCommand();
         cmd.CommandText = Sql.ListActiveSql;
         cmd.Parameters.AddWithValue("@now", nowTicks);
         cmd.Parameters.AddWithValue("@kind", kindFilter.HasValue ? (int)kindFilter.Value : DBNull.Value);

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
         return new(LeaseError.StoreUnavailable($"SQLite list active failed: {ex.Message}"));
      }
      finally
      {
         _gate.Release();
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

      await _gate.WaitAsync(ct).ConfigureAwait(false);

      try
      {
         if (Volatile.Read(ref _disposed) != 0)
         {
            return new(LeaseError.StoreDisposed());
         }

         var conn = await EnsureInitializedLockedAsync(forceCreateSchema: false, ct).ConfigureAwait(false);
         var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
         var list = new List<LeaseSnapshot>();

         await using var cmd = conn.CreateCommand();
         cmd.CommandText = Sql.ListByOwnerSql;
         cmd.Parameters.AddWithValue("@ownerId", ownerId);
         cmd.Parameters.AddWithValue("@now", nowTicks);

         await using var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);

         while (await reader.ReadAsync(ct).ConfigureAwait(false))
         {
            list.Add(ReadSnapshot(reader));
         }

         return new(list);
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"SQLite list by owner failed: {ex.Message}"));
      }
      finally
      {
         _gate.Release();
      }
   }

   /// <inheritdoc />
   public async ValueTask<Result<int, LeaseError>> PurgeExpiredAsync(CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      await _gate.WaitAsync(ct).ConfigureAwait(false);

      try
      {
         if (Volatile.Read(ref _disposed) != 0)
         {
            return new(LeaseError.StoreDisposed());
         }

         var conn = await EnsureInitializedLockedAsync(forceCreateSchema: false, ct).ConfigureAwait(false);
         var nowTicks = _timeProvider.GetUtcNow().UtcTicks;

         await using var cmd = conn.CreateCommand();
         cmd.CommandText = Sql.PurgeExpiredSql;
         cmd.Parameters.AddWithValue("@now", nowTicks);

         var deleted = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
         return new(deleted);
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"SQLite purge failed: {ex.Message}"));
      }
      finally
      {
         _gate.Release();
      }
   }

   /// <inheritdoc />
   public async ValueTask DisposeAsync()
   {
      if (Interlocked.Exchange(ref _disposed, 1) != 0)
      {
         return;
      }

      await _gate.WaitAsync().ConfigureAwait(false);

      try
      {
         if (_connection is not null)
         {
            await _connection.DisposeAsync().ConfigureAwait(false);
            _connection = null;
         }
      }
      finally
      {
         _gate.Release();
      }
   }

   private async ValueTask<SqliteConnection> EnsureInitializedLockedAsync(bool forceCreateSchema, CancellationToken ct)
   {
      if (_initialized && _connection is { State: ConnectionState.Open })
      {
         if (forceCreateSchema && !_schemaEnsured)
         {
            await using var schemaCmd = _connection.CreateCommand();
            schemaCmd.CommandText = Sql.CreateSchemaSql;

            await schemaCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            _schemaEnsured = true;
         }

         return _connection;
      }

      if (_connection is not null)
      {
         await _connection.DisposeAsync().ConfigureAwait(false);
         _connection = null;
         _initialized = false;
         _schemaEnsured = false;
      }

      var connection = new SqliteConnection(_options.ConnectionString);

      try
      {
         await connection.OpenAsync(ct).ConfigureAwait(false);

         await using (var pragma = connection.CreateCommand())
         {
            pragma.CommandText = BuildPragmaSql();
            await pragma.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
         }

         if (forceCreateSchema || _options.AutoCreateSchema)
         {
            await using var schemaCmd = connection.CreateCommand();
            schemaCmd.CommandText = Sql.CreateSchemaSql;
            await schemaCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            _schemaEnsured = true;
         }

         _connection = connection;
         _initialized = true;
         return connection;
      }
      catch
      {
         await connection.DisposeAsync().ConfigureAwait(false);
         throw;
      }
   }

   internal string BuildPragmaSql()
   {
      var busyMs = Math.Max(0, _options.BusyTimeoutMilliseconds).ToString(CultureInfo.InvariantCulture);
      var syncMode = _options.FullSynchronousWal ? "FULL" : "NORMAL";

      return _options.EnableWalMode
         ? $"PRAGMA journal_mode = WAL; PRAGMA synchronous = {syncMode}; PRAGMA temp_store = MEMORY; PRAGMA busy_timeout = {busyMs};"
         : $"PRAGMA temp_store = MEMORY; PRAGMA busy_timeout = {busyMs};";
   }

   private void ResetConnectionIfClosedLocked()
   {
      if (_connection is not null && _connection.State != ConnectionState.Open)
      {
         _connection.Dispose();
         _connection = null;
         _initialized = false;
         _schemaEnsured = false;
      }
   }

   private static async ValueTask TryRollbackLockedAsync(SqliteTransaction tx, bool committed)
   {
      if (committed)
      {
         return;
      }

      try
      {
         await tx.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
      }
      catch
      {
         // ignored
      }
   }

   private static long AddTicksSaturating(long nowTicks, long deltaTicks)
   {
      var maxTicks = DateTimeOffset.MaxValue.UtcTicks;
      return deltaTicks >= maxTicks - nowTicks ? maxTicks : nowTicks + deltaTicks;
   }

   private static void AddResourceParams(SqliteCommand cmd, LeaseResource resource)
   {
      cmd.Parameters.AddWithValue("@kind", (int)resource.Kind);
      cmd.Parameters.AddWithValue("@scope", resource.Scope);
      cmd.Parameters.AddWithValue("@key", resource.Key);
   }

   private static LeaseSnapshot ReadSnapshot(SqliteDataReader reader)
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
