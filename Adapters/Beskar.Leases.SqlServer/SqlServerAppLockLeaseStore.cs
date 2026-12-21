using System.Collections.Concurrent;
using System.Data;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Memory.Results;
using Microsoft.Data.SqlClient;

namespace Beskar.Leases.SqlServer;

/// <summary>
/// Native SQL Server session-scoped application lock <see cref="ILeaseStore"/> powered by
/// <c>sp_getapplock</c> and <c>sp_releaseapplock</c>, SHA-256 case-sensitive resource names,
/// cluster-wide monotonic fencing tokens backed by a SQL Server <c>SEQUENCE</c>, and automatic server cleanup on disconnect.
/// </summary>
public sealed class SqlServerAppLockLeaseStore : ILeaseStore
{
   private readonly SqlServerLeaseStoreOptions _options;
   private readonly TimeProvider _timeProvider;
   private readonly ConcurrentDictionary<string, SqlServerAppLockHeldConnection> _held = new(StringComparer.Ordinal);
   private readonly SemaphoreSlim _initGate = new(1, 1);
   private readonly string _acquireBatchSql;
   private readonly string _upgradeBatchSql;
   private readonly string _pingSql;
   private volatile bool _sequenceInitialized;
   private int _disposed;

   /// <summary>Initializes a new <see cref="SqlServerAppLockLeaseStore"/> from a connection string.</summary>
   public SqlServerAppLockLeaseStore(string connectionString, TimeProvider? timeProvider = null)
      : this(new SqlServerLeaseStoreOptions { ConnectionString = connectionString }, timeProvider)
   {
   }

   /// <summary>Initializes a new <see cref="SqlServerAppLockLeaseStore"/> from store options.</summary>
   public SqlServerAppLockLeaseStore(SqlServerLeaseStoreOptions options, TimeProvider? timeProvider = null)
   {
      ArgumentNullException.ThrowIfNull(options);

      var cloned = options.Clone();

      if (string.IsNullOrWhiteSpace(cloned.ConnectionString))
      {
         throw new ArgumentException("SQL Server ConnectionString must be provided.", nameof(options));
      }

      SqlServerLeaseSql.ValidateIdentifier(cloned.SchemaName, nameof(options.SchemaName));
      SqlServerLeaseSql.ValidateIdentifier(cloned.TablePrefix, nameof(options.TablePrefix));

      _options = cloned;
      _timeProvider = timeProvider ?? TimeProvider.System;
      FenceSequence = $"[{cloned.SchemaName}].[{cloned.TablePrefix}_AppLockFenceSeq]";

      CreateSequenceSql = $"""
         SET NOCOUNT ON;
         SET XACT_ABORT ON;
         BEGIN TRAN;

         DECLARE @seqLock INT;
         EXEC @seqLock = sp_getapplock @Resource = N'bsklse_seq:{cloned.SchemaName}:{cloned.TablePrefix}', @LockMode = 'Exclusive', @LockOwner = 'Transaction', @LockTimeout = 30000;
         IF @seqLock < 0
         BEGIN
            ROLLBACK TRAN;
            THROW 50002, N'Failed to acquire SQL Server sequence initialization lock.', 1;
         END;

         IF OBJECT_ID(N'{FenceSequence}', N'SO') IS NULL
         BEGIN
            CREATE SEQUENCE {FenceSequence} AS BIGINT START WITH 1 INCREMENT BY 1;
         END;

         COMMIT TRAN;
         """;

      _acquireBatchSql = $"""
         SET NOCOUNT ON;
         DECLARE @lockResult INT;
         EXEC @lockResult = sp_getapplock @Resource = @Resource, @LockMode = @LockMode, @LockOwner = 'Session', @LockTimeout = 0;
         IF @lockResult >= 0
         BEGIN
            {SqlServerLeaseSql.ServerClockDeclarationSql}
            SELECT @lockResult AS LockResult, NEXT VALUE FOR {FenceSequence} AS FencingToken, @nowTicks AS NowTicks;
         END
         ELSE
         BEGIN
            SELECT @lockResult AS LockResult, CAST(0 AS BIGINT) AS FencingToken, CAST(0 AS BIGINT) AS NowTicks;
         END;
         """;

      _upgradeBatchSql = $"""
         SET NOCOUNT ON;
         DECLARE @lockResult INT;
         EXEC @lockResult = sp_getapplock @Resource = @Resource, @LockMode = 'Exclusive', @LockOwner = 'Session', @LockTimeout = 0;
         IF @lockResult >= 0
         BEGIN
            EXEC sp_releaseapplock @Resource = @Resource, @LockOwner = 'Session';
            {SqlServerLeaseSql.ServerClockDeclarationSql}
            SELECT @lockResult AS LockResult, NEXT VALUE FOR {FenceSequence} AS FencingToken, @nowTicks AS NowTicks;
         END
         ELSE
         BEGIN
            SELECT @lockResult AS LockResult, CAST(0 AS BIGINT) AS FencingToken, CAST(0 AS BIGINT) AS NowTicks;
         END;
         """;

      _pingSql = $"""
         SET NOCOUNT ON;
         {SqlServerLeaseSql.ServerClockDeclarationSql}
         SELECT @nowTicks;
         """;
   }

   /// <summary>Gets the bracket-quoted SQL Server sequence identifier used for cluster-wide monotonic fencing tokens.</summary>
   public string FenceSequence { get; }

   /// <summary>Gets the DDL batch creating the cluster-wide monotonic fencing sequence.</summary>
   public string CreateSequenceSql { get; }

   /// <summary>Formats a fixed-length, case-sensitive SHA-256 SQL Server <c>sp_getapplock</c> resource identifier.</summary>
   public static string FormatAppLockResourceName(LeaseResource resource)
      => $"bsklse:{resource.ComputeSha256Hex()}";

   /// <summary>Creates the cluster-wide fencing sequence if it does not already exist.</summary>
   public async ValueTask EnsureSequenceAsync(CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         throw new ObjectDisposedException(nameof(SqlServerAppLockLeaseStore));
      }

      if (_sequenceInitialized)
      {
         return;
      }

      await _initGate.WaitAsync(ct).ConfigureAwait(false);

      try
      {
         if (Volatile.Read(ref _disposed) != 0)
         {
            throw new ObjectDisposedException(nameof(SqlServerAppLockLeaseStore));
         }

         if (_sequenceInitialized)
         {
            return;
         }

         await using var conn = new SqlConnection(_options.ConnectionString);
         await conn.OpenAsync(ct).ConfigureAwait(false);
         await using var cmd = new SqlCommand(CreateSequenceSql, conn);
         await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
         _sequenceInitialized = true;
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

      if (request.Mode == LeaseMode.Semaphore)
      {
         return new(LeaseError.InvalidOptions("SQL Server sp_getapplock supports Exclusive and Read modes; use SqlServerLeaseStore for counting semaphores."));
      }

      var validation = LeaseValidation.ValidateAcquireParameters(
         request.Resource,
         request.Mode,
         request.OwnerId,
         request.LeaseId,
         request.Ttl,
         1,
         request.Metadata);

      if (validation.Failed)
      {
         return new(validation.Error);
      }

      if (_held.ContainsKey(request.LeaseId))
      {
         return new(LeaseError.AlreadyHeld(request.Resource));
      }

      var resourceName = FormatAppLockResourceName(request.Resource);
      var lockMode = request.Mode == LeaseMode.Read ? "Shared" : "Exclusive";
      SqlConnection? conn = null;
      var handedOff = false;
      var lockCommandSent = false;

      try
      {
         await EnsureSequenceIfEnabledAsync(ct).ConfigureAwait(false);

         conn = new SqlConnection(_options.ConnectionString);
         await conn.OpenAsync(ct).ConfigureAwait(false);

         await using var cmd = new SqlCommand(_acquireBatchSql, conn);
         cmd.Parameters.Add("@Resource", SqlDbType.NVarChar, 255).Value = resourceName;
         cmd.Parameters.Add("@LockMode", SqlDbType.VarChar, 32).Value = lockMode;
         AddNowParam(cmd);

         var lockCode = -1;
         var rawToken = 0L;
         var nowTicks = 0L;
         lockCommandSent = true;

         await using (var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
         {
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
               lockCode = reader.GetInt32(0);
               rawToken = reader.GetInt64(1);
               nowTicks = reader.GetInt64(2);
            }
         }

         if (lockCode < 0)
         {
            lockCommandSent = false;
            return new(LeaseError.AlreadyHeld(request.Resource));
         }

         if (rawToken <= 0)
         {
            return new(LeaseError.AlreadyHeld(request.Resource));
         }

         var now = new DateTimeOffset(nowTicks, TimeSpan.Zero);
         var expires = AddTimeSpanSaturating(now, request.Ttl);
         var token = new FencingToken(unchecked((ulong)rawToken));

         var held = new SqlServerAppLockHeldConnection
         {
            Connection = conn,
            Resource = request.Resource,
            AppLockResourceName = resourceName,
            Mode = request.Mode,
            OwnerId = request.OwnerId,
            LeaseId = request.LeaseId,
            FencingToken = token,
            AcquiredAtUtc = now,
            ExpiresAtUtc = expires,
            Metadata = request.Metadata
         };

         if (Volatile.Read(ref _disposed) != 0)
         {
            await ReleaseAndDisposeSafeAsync(conn, resourceName).ConfigureAwait(false);
            conn = null;
            return new(LeaseError.StoreDisposed());
         }

         if (!_held.TryAdd(request.LeaseId, held))
         {
            await ReleaseAndDisposeSafeAsync(conn, resourceName).ConfigureAwait(false);
            conn = null;
            return new(LeaseError.AlreadyHeld(request.Resource));
         }

         handedOff = true;
         return new(new LeaseGrant(request.Resource, request.Mode, request.OwnerId, request.LeaseId, token, now, expires, 1, 1));
      }
      catch (Exception ex) when (ex is not OperationCanceledException && ct.IsCancellationRequested)
      {
         throw new OperationCanceledException(ex.Message, ex, ct);
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"SQL Server sp_getapplock failed: {ex.Message}"));
      }
      finally
      {
         if (!handedOff && conn is not null)
         {
            if (lockCommandSent)
            {
               await ReleaseAndDisposeSafeAsync(conn, resourceName).ConfigureAwait(false);
            }
            else
            {
               await conn.DisposeAsync().ConfigureAwait(false);
            }
         }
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

      if (!_held.TryGetValue(leaseId, out var held) || held.Resource != resource)
      {
         return new(LeaseError.LeaseLost(resource));
      }

      await held.Gate.WaitAsync(ct).ConfigureAwait(false);
      var connectionBroken = false;

      try
      {
         if (held.Released || held.FencingToken != fencingToken || held.Resource != resource)
         {
            return new(LeaseError.LeaseLost(resource));
         }

         await using var ping = new SqlCommand(_pingSql, held.Connection);
         AddNowParam(ping);
         var scalar = await ping.ExecuteScalarAsync(ct).ConfigureAwait(false);
         var nowTicks = scalar is long ticks ? ticks : _timeProvider.GetUtcNow().UtcTicks;

         var newExp = AddTimeSpanSaturating(new DateTimeOffset(nowTicks, TimeSpan.Zero), ttl);
         held.ExpiresAtUtc = newExp;
         return new(newExp);
      }
      catch (OperationCanceledException)
      {
         throw;
      }
      catch (Exception ex) when (ct.IsCancellationRequested)
      {
         throw new OperationCanceledException(ex.Message, ex, ct);
      }
      catch (Exception)
      {
         connectionBroken = true;
      }
      finally
      {
         held.Gate.Release();
      }

      if (connectionBroken)
      {
         await ReleaseAsync(resource, leaseId, fencingToken, CancellationToken.None).ConfigureAwait(false);
      }

      return new(LeaseError.LeaseLost(resource));
   }

   /// <inheritdoc />
   public async ValueTask<VoidResult<LeaseError>> ReleaseAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      CancellationToken ct = default)
   {
      if (!_held.TryGetValue(leaseId, out var held))
      {
         return Volatile.Read(ref _disposed) != 0
            ? new(LeaseError.StoreDisposed())
            : new(LeaseError.LeaseLost(resource));
      }

      await held.Gate.WaitAsync(CancellationToken.None).ConfigureAwait(false);

      try
      {
         if (held.Released || held.FencingToken != fencingToken || held.Resource != resource)
         {
            return new(LeaseError.LeaseLost(resource));
         }

         held.Released = true;
         _held.TryRemove(new KeyValuePair<string, SqlServerAppLockHeldConnection>(leaseId, held));

         await ReleaseAndDisposeSafeAsync(held.Connection, held.AppLockResourceName).ConfigureAwait(false);
         return new();
      }
      finally
      {
         held.Gate.Release();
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

      if (!_held.TryGetValue(leaseId, out var held) || held.Resource != resource)
      {
         return new(LeaseError.LeaseLost(resource));
      }

      await held.Gate.WaitAsync(ct).ConfigureAwait(false);

      try
      {
         if (held.Released || held.FencingToken != fencingToken || held.Resource != resource)
         {
            return new(LeaseError.LeaseLost(resource));
         }

         if (held.Mode != LeaseMode.Read)
         {
            return new(LeaseError.InvalidModeTransition("Only active Read leases can be upgraded to Exclusive."));
         }

         await using var upgradeCmd = new SqlCommand(_upgradeBatchSql, held.Connection);
         upgradeCmd.Parameters.Add("@Resource", SqlDbType.NVarChar, 255).Value = held.AppLockResourceName;
         AddNowParam(upgradeCmd);

         var lockCode = -1;
         var rawToken = 0L;
         var nowTicks = 0L;

         await using (var reader = await upgradeCmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
         {
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
               lockCode = reader.GetInt32(0);
               rawToken = reader.GetInt64(1);
               nowTicks = reader.GetInt64(2);
            }
         }

         if (lockCode < 0 || rawToken <= 0)
         {
            return new(LeaseError.UpgradeBlocked(resource));
         }

         var newToken = new FencingToken(unchecked((ulong)rawToken));
         var newExp = AddTimeSpanSaturating(new DateTimeOffset(nowTicks, TimeSpan.Zero), ttl);
         held.Mode = LeaseMode.Exclusive;
         held.FencingToken = newToken;
         held.ExpiresAtUtc = newExp;

         return new(new LeaseGrant(resource, LeaseMode.Exclusive, held.OwnerId, leaseId, newToken, held.AcquiredAtUtc, newExp, 1, 1));
      }
      catch (Exception ex) when (ex is not OperationCanceledException && ct.IsCancellationRequested)
      {
         throw new OperationCanceledException(ex.Message, ex, ct);
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"SQL Server sp_getapplock upgrade failed: {ex.Message}"));
      }
      finally
      {
         held.Gate.Release();
      }
   }

   /// <inheritdoc />
   public ValueTask<Result<LeaseGrant, LeaseError>> DowngradeAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      TimeSpan ttl,
      CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return ValueTask.FromResult<Result<LeaseGrant, LeaseError>>(new(LeaseError.StoreDisposed()));
      }

      var ttlValidation = LeaseValidation.ValidateTtl(ttl);

      if (ttlValidation.Failed)
      {
         return ValueTask.FromResult<Result<LeaseGrant, LeaseError>>(new(ttlValidation.Error));
      }

      return ValueTask.FromResult<Result<LeaseGrant, LeaseError>>(new(
         LeaseError.InvalidModeTransition("SQL Server sp_getapplock does not support atomic exclusive-to-shared downgrade without releasing the lock; use SqlServerLeaseStore for atomic downgrades.")));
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

      var count = 0;

      foreach (var pair in _held)
      {
         if (pair.Value.Resource == resource && (string.IsNullOrEmpty(leaseId) || string.Equals(pair.Key, leaseId, StringComparison.Ordinal)))
         {
            if (await ForceReleaseHeldAsync(pair.Key, pair.Value).ConfigureAwait(false))
            {
               count++;
            }
         }
      }

      return new(count);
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

      var affected = new HashSet<LeaseResource>();

      foreach (var pair in _held)
      {
         if (string.Equals(pair.Value.OwnerId, ownerId, StringComparison.Ordinal))
         {
            if (await ForceReleaseHeldAsync(pair.Key, pair.Value).ConfigureAwait(false))
            {
               affected.Add(pair.Value.Resource);
            }
         }
      }

      return new(new List<LeaseResource>(affected));
   }

   /// <inheritdoc />
   public ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> InspectAsync(
      LeaseResource resource,
      CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return ValueTask.FromResult<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>>(new(LeaseError.StoreDisposed()));
      }

      var list = new List<LeaseSnapshot>();

      foreach (var held in _held.Values)
      {
         if (held.Resource == resource)
         {
            list.Add(new LeaseSnapshot(held.Resource, held.Mode, held.OwnerId, held.LeaseId, held.FencingToken, held.AcquiredAtUtc, held.ExpiresAtUtc, 1, held.Metadata));
         }
      }

      return ValueTask.FromResult<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>>(new(list));
   }

   /// <inheritdoc />
   public ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> ListActiveAsync(
      LeaseResourceKind? kindFilter = null,
      string? scopePrefix = null,
      CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return ValueTask.FromResult<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>>(new(LeaseError.StoreDisposed()));
      }

      var list = new List<LeaseSnapshot>();

      foreach (var held in _held.Values)
      {
         if (kindFilter.HasValue && held.Resource.Kind != kindFilter.Value)
         {
            continue;
         }

         if (!string.IsNullOrEmpty(scopePrefix) && !held.Resource.Scope.StartsWith(scopePrefix, StringComparison.Ordinal))
         {
            continue;
         }

         list.Add(new LeaseSnapshot(held.Resource, held.Mode, held.OwnerId, held.LeaseId, held.FencingToken, held.AcquiredAtUtc, held.ExpiresAtUtc, 1, held.Metadata));
      }

      return ValueTask.FromResult<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>>(new(list));
   }

   /// <inheritdoc />
   public ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> ListByOwnerAsync(
      string ownerId,
      CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return ValueTask.FromResult<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>>(new(LeaseError.StoreDisposed()));
      }

      var ownerValidation = LeaseValidation.ValidateOwnerId(ownerId);

      if (ownerValidation.Failed)
      {
         return ValueTask.FromResult<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>>(new(ownerValidation.Error));
      }

      var list = new List<LeaseSnapshot>();

      foreach (var held in _held.Values)
      {
         if (string.Equals(held.OwnerId, ownerId, StringComparison.Ordinal))
         {
            list.Add(new LeaseSnapshot(held.Resource, held.Mode, held.OwnerId, held.LeaseId, held.FencingToken, held.AcquiredAtUtc, held.ExpiresAtUtc, 1, held.Metadata));
         }
      }

      return ValueTask.FromResult<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>>(new(list));
   }

   /// <inheritdoc />
   public ValueTask<Result<int, LeaseError>> PurgeExpiredAsync(CancellationToken ct = default)
      => Volatile.Read(ref _disposed) != 0
         ? ValueTask.FromResult<Result<int, LeaseError>>(new(LeaseError.StoreDisposed()))
         : ValueTask.FromResult<Result<int, LeaseError>>(new(0));

   /// <inheritdoc />
   public async ValueTask DisposeAsync()
   {
      if (Interlocked.Exchange(ref _disposed, 1) != 0)
      {
         return;
      }

      foreach (var pair in _held)
      {
         await ForceReleaseHeldAsync(pair.Key, pair.Value).ConfigureAwait(false);
      }
   }

   private async ValueTask<bool> ForceReleaseHeldAsync(string leaseId, SqlServerAppLockHeldConnection held)
   {
      await held.Gate.WaitAsync(CancellationToken.None).ConfigureAwait(false);

      try
      {
         if (held.Released)
         {
            return false;
         }

         held.Released = true;
         _held.TryRemove(new KeyValuePair<string, SqlServerAppLockHeldConnection>(leaseId, held));

         await ReleaseAndDisposeSafeAsync(held.Connection, held.AppLockResourceName).ConfigureAwait(false);
         return true;
      }
      finally
      {
         held.Gate.Release();
      }
   }

   private ValueTask EnsureSequenceIfEnabledAsync(CancellationToken ct)
      => _options.AutoCreateSchema && !_sequenceInitialized ? EnsureSequenceAsync(ct) : ValueTask.CompletedTask;

   private void AddNowParam(SqlCommand cmd)
      => cmd.Parameters.Add("@now", SqlDbType.BigInt).Value =
         _options.UseClientClock ? _timeProvider.GetUtcNow().UtcTicks : DBNull.Value;

   private static async ValueTask ReleaseAndDisposeSafeAsync(SqlConnection connection, string resourceName)
   {
      var released = false;

      try
      {
         if (connection.State == ConnectionState.Open)
         {
            await using var cmd = new SqlCommand("sp_releaseapplock", connection)
            {
               CommandType = CommandType.StoredProcedure,
               CommandTimeout = 5
            };
            cmd.Parameters.Add("@Resource", SqlDbType.NVarChar, 255).Value = resourceName;
            cmd.Parameters.Add("@LockOwner", SqlDbType.VarChar, 32).Value = "Session";
            await cmd.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
            released = true;
         }
      }
      catch
      {
         // ignored
      }

      if (!released && connection.State == ConnectionState.Open)
      {
         try
         {
            SqlConnection.ClearPool(connection);
         }
         catch
         {
            // ignored
         }
      }

      try
      {
         await connection.DisposeAsync().ConfigureAwait(false);
      }
      catch
      {
         // ignored
      }
   }

   private static DateTimeOffset AddTimeSpanSaturating(DateTimeOffset now, TimeSpan ttl)
   {
      var remaining = DateTimeOffset.MaxValue.UtcTicks - now.UtcTicks;
      return ttl.Ticks >= remaining ? DateTimeOffset.MaxValue : now.Add(ttl);
   }
}
