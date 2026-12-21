using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Data;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Memory.Results;
using Npgsql;
using NpgsqlTypes;

namespace Beskar.Leases.PostgreSql;

/// <summary>
/// High-speed session-bound PostgreSQL advisory lock <see cref="ILeaseStore"/> using native
/// <c>pg_try_advisory_lock</c> / <c>pg_try_advisory_lock_shared</c>, cluster-wide monotonic
/// fencing tokens backed by a PostgreSQL <c>SEQUENCE</c>, atomic in-place upgrade/downgrade,
/// and automatic lock release by PostgreSQL if the holding node's connection drops.
/// </summary>
public sealed class PostgresAdvisoryLeaseStore : ILeaseStore
{
   private readonly NpgsqlDataSource _dataSource;
   private readonly bool _ownsDataSource;

   private readonly PostgreSqlLeaseStoreOptions _options;
   private readonly TimeProvider _timeProvider;
   private readonly ConcurrentDictionary<string, PostgresAdvisoryHeldConnection> _held = new(StringComparer.Ordinal);
   private readonly SemaphoreSlim _initGate = new(1, 1);

   private readonly string _acquireExclusiveSql;
   private readonly string _acquireSharedSql;
   private readonly string _upgradeSql;
   private readonly string _downgradeSql;
   private volatile bool _sequenceInitialized;
   private int _disposed;

   /// <summary>Initializes a new <see cref="PostgresAdvisoryLeaseStore"/>.</summary>
   public PostgresAdvisoryLeaseStore(PostgreSqlLeaseStoreOptions options, TimeProvider? timeProvider = null)
   {
      ArgumentNullException.ThrowIfNull(options);

      var cloned = options.Clone();
      PostgreSqlLeaseSql.ValidateIdentifier(cloned.SchemaName, nameof(options.SchemaName));
      PostgreSqlLeaseSql.ValidateTablePrefix(cloned.TablePrefix, nameof(options.TablePrefix));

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
      FenceSequence = $"\"{cloned.SchemaName}\".\"{cloned.TablePrefix}_adv_fence_seq\"";
      CreateSequenceSql = $"CREATE SEQUENCE IF NOT EXISTS {FenceSequence} AS BIGINT MINVALUE 1 START WITH 1 INCREMENT BY 1;";

      var seqLiteral = $"'{FenceSequence}'";
      _acquireExclusiveSql = $"""
         WITH {PostgreSqlLeaseSql.ServerClockCteSql}
         SELECT CASE WHEN pg_try_advisory_lock(@key) THEN nextval({seqLiteral}) ELSE 0::BIGINT END AS token,
                clk.now_ticks
         FROM clk;
         """;

      _acquireSharedSql = $"""
         WITH {PostgreSqlLeaseSql.ServerClockCteSql}
         SELECT CASE WHEN pg_try_advisory_lock_shared(@key) THEN nextval({seqLiteral}) ELSE 0::BIGINT END AS token,
                clk.now_ticks
         FROM clk;
         """;

      _upgradeSql = $"""
         WITH {PostgreSqlLeaseSql.ServerClockCteSql}
         SELECT CASE WHEN pg_try_advisory_lock(@key)
                     THEN CASE WHEN pg_advisory_unlock_shared(@key)
                               THEN nextval({seqLiteral})
                               ELSE -1::BIGINT
                          END
                     ELSE 0::BIGINT
                END AS token,
                clk.now_ticks
         FROM clk;
         """;

      _downgradeSql = $"""
         WITH {PostgreSqlLeaseSql.ServerClockCteSql}
         SELECT CASE WHEN pg_try_advisory_lock_shared(@key)
                     THEN CASE WHEN pg_advisory_unlock(@key)
                               THEN nextval({seqLiteral})
                               ELSE -1::BIGINT
                          END
                     ELSE 0::BIGINT
                END AS token,
                clk.now_ticks
         FROM clk;
         """;
   }

   /// <summary>Gets the quoted PostgreSQL sequence identifier used for cluster-wide monotonic fencing tokens.</summary>
   public string FenceSequence { get; }

   /// <summary>Gets the DDL statement creating the cluster-wide monotonic fencing sequence.</summary>
   public string CreateSequenceSql { get; }

   /// <summary>Computes the collision-resistant, deterministic 64-bit signed PostgreSQL advisory lock key for <paramref name="resource"/>.</summary>
   public static long ComputeAdvisoryKey(LeaseResource resource)
   {
      Span<byte> digest = stackalloc byte[32];
      resource.ComputeSha256(digest);
      return BinaryPrimitives.ReadInt64LittleEndian(digest[..8]);
   }

   /// <summary>Creates the cluster-wide fencing sequence if it does not already exist.</summary>
   public async ValueTask EnsureSequenceAsync(CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         throw new ObjectDisposedException(nameof(PostgresAdvisoryLeaseStore));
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
            throw new ObjectDisposedException(nameof(PostgresAdvisoryLeaseStore));
         }

         if (_sequenceInitialized)
         {
            return;
         }

         var (classId, objId) = PostgreSqlLeaseSql.ComputeSchemaLockKey(_options.SchemaName, _options.TablePrefix, "adv_seq");
         await using var conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
         await using var tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

         await using (var lockCmd = new NpgsqlCommand("SELECT pg_advisory_xact_lock(@lockClassId, @lockObjId);", conn, tx))
         {
            lockCmd.Parameters.AddWithValue("lockClassId", NpgsqlDbType.Integer, classId);
            lockCmd.Parameters.AddWithValue("lockObjId", NpgsqlDbType.Integer, objId);
            await lockCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
         }

         await using (var ddlCmd = new NpgsqlCommand(CreateSequenceSql, conn, tx))
         {
            await ddlCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
         }

         await tx.CommitAsync(ct).ConfigureAwait(false);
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
         return new(LeaseError.InvalidOptions("PostgreSQL advisory locks support Exclusive and Read modes; use PostgreSqlLeaseStore for counting semaphores."));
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

      var advisoryKey = ComputeAdvisoryKey(request.Resource);
      var lockSql = request.Mode == LeaseMode.Read ? _acquireSharedSql : _acquireExclusiveSql;
      NpgsqlConnection? conn = null;
      var handedOff = false;
      var lockCommandSent = false;

      try
      {
         await EnsureSequenceIfEnabledAsync(ct).ConfigureAwait(false);

         conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
         await using var cmd = new NpgsqlCommand(lockSql, conn);
         cmd.Parameters.AddWithValue("key", NpgsqlDbType.Bigint, advisoryKey);
         AddNowParam(cmd.Parameters);

         var rawToken = 0L;
         var nowTicks = 0L;
         lockCommandSent = true;

         await using (var reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
         {
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
               rawToken = reader.GetInt64(0);
               nowTicks = reader.GetInt64(1);
            }
         }

         if (rawToken <= 0)
         {
            lockCommandSent = false;
            return new(LeaseError.AlreadyHeld(request.Resource));
         }

         var now = new DateTimeOffset(nowTicks, TimeSpan.Zero);
         var expires = AddTimeSpanSaturating(now, request.Ttl);
         var token = new FencingToken(unchecked((ulong)rawToken));

         var held = new PostgresAdvisoryHeldConnection
         {
            Connection = conn,
            Resource = request.Resource,
            Mode = request.Mode,
            AdvisoryKey = advisoryKey,
            OwnerId = request.OwnerId,
            LeaseId = request.LeaseId,
            FencingToken = token,
            AcquiredAtUtc = now,
            ExpiresAtUtc = expires,
            Metadata = request.Metadata
         };

         if (Volatile.Read(ref _disposed) != 0)
         {
            await UnlockAndDisposeSafeAsync(conn, request.Mode, advisoryKey).ConfigureAwait(false);
            conn = null;
            return new(LeaseError.StoreDisposed());
         }

         if (!_held.TryAdd(request.LeaseId, held))
         {
            await UnlockAndDisposeSafeAsync(conn, request.Mode, advisoryKey).ConfigureAwait(false);
            conn = null;
            return new(LeaseError.AlreadyHeld(request.Resource));
         }

         handedOff = true;

         return new(new LeaseGrant(
            request.Resource,
            request.Mode,
            request.OwnerId,
            request.LeaseId,
            token,
            now,
            expires,
            1,
            1));
      }
      catch (Exception ex) when (ex is not OperationCanceledException && ct.IsCancellationRequested)
      {
         throw new OperationCanceledException(ex.Message, ex, ct);
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"PostgreSQL advisory lock failed: {ex.Message}"));
      }
      finally
      {
         if (!handedOff && conn is not null)
         {
            if (lockCommandSent)
            {
               await UnlockAndDisposeSafeAsync(conn, request.Mode, advisoryKey).ConfigureAwait(false);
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

         await using var ping = new NpgsqlCommand(
            $"WITH {PostgreSqlLeaseSql.ServerClockCteSql} SELECT clk.now_ticks FROM clk;",
            held.Connection);
         AddNowParam(ping.Parameters);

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
         _held.TryRemove(new KeyValuePair<string, PostgresAdvisoryHeldConnection>(leaseId, held));

         await UnlockAndDisposeSafeAsync(held.Connection, held.Mode, held.AdvisoryKey).ConfigureAwait(false);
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

         await using var upgradeCmd = new NpgsqlCommand(_upgradeSql, held.Connection);
         upgradeCmd.Parameters.AddWithValue("key", NpgsqlDbType.Bigint, held.AdvisoryKey);
         AddNowParam(upgradeCmd.Parameters);

         var rawToken = 0L;
         var nowTicks = 0L;

         await using (var reader = await upgradeCmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
         {
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
               rawToken = reader.GetInt64(0);
               nowTicks = reader.GetInt64(1);
            }
         }

         if (rawToken == 0)
         {
            return new(LeaseError.UpgradeBlocked(resource));
         }

         if (rawToken < 0)
         {
            try
            {
               await using var rollbackUnlock = new NpgsqlCommand("SELECT pg_advisory_unlock(@key);", held.Connection) { CommandTimeout = 5 };
               rollbackUnlock.Parameters.AddWithValue("key", NpgsqlDbType.Bigint, held.AdvisoryKey);
               await rollbackUnlock.ExecuteScalarAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch
            {
               // ignored
            }

            return new(LeaseError.LeaseLost(resource));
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
         return new(LeaseError.StoreUnavailable($"PostgreSQL advisory upgrade failed: {ex.Message}"));
      }
      finally
      {
         held.Gate.Release();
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

         if (held.Mode != LeaseMode.Exclusive)
         {
            return new(LeaseError.InvalidModeTransition("Only active Exclusive leases can be downgraded to Read."));
         }

         await using var downgradeCmd = new NpgsqlCommand(_downgradeSql, held.Connection);
         downgradeCmd.Parameters.AddWithValue("key", NpgsqlDbType.Bigint, held.AdvisoryKey);
         AddNowParam(downgradeCmd.Parameters);

         var rawToken = 0L;
         var nowTicks = 0L;

         await using (var reader = await downgradeCmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
         {
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
               rawToken = reader.GetInt64(0);
               nowTicks = reader.GetInt64(1);
            }
         }

         if (rawToken <= 0)
         {
            return new(LeaseError.LeaseLost(resource));
         }

         var newToken = new FencingToken(unchecked((ulong)rawToken));
         var newExp = AddTimeSpanSaturating(new DateTimeOffset(nowTicks, TimeSpan.Zero), ttl);
         held.Mode = LeaseMode.Read;
         held.FencingToken = newToken;
         held.ExpiresAtUtc = newExp;

         return new(new LeaseGrant(resource, LeaseMode.Read, held.OwnerId, leaseId, newToken, held.AcquiredAtUtc, newExp, 1, 1));
      }
      catch (Exception ex) when (ex is not OperationCanceledException && ct.IsCancellationRequested)
      {
         throw new OperationCanceledException(ex.Message, ex, ct);
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"PostgreSQL advisory downgrade failed: {ex.Message}"));
      }
      finally
      {
         held.Gate.Release();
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

      if (_ownsDataSource)
      {
         await _dataSource.DisposeAsync().ConfigureAwait(false);
      }
   }

   private async ValueTask<bool> ForceReleaseHeldAsync(string leaseId, PostgresAdvisoryHeldConnection held)
   {
      await held.Gate.WaitAsync(CancellationToken.None).ConfigureAwait(false);

      try
      {
         if (held.Released)
         {
            return false;
         }

         held.Released = true;
         _held.TryRemove(new KeyValuePair<string, PostgresAdvisoryHeldConnection>(leaseId, held));

         await UnlockAndDisposeSafeAsync(held.Connection, held.Mode, held.AdvisoryKey).ConfigureAwait(false);
         return true;
      }
      finally
      {
         held.Gate.Release();
      }
   }

   private ValueTask EnsureSequenceIfEnabledAsync(CancellationToken ct)
      => _options.AutoCreateSchema && !_sequenceInitialized ? EnsureSequenceAsync(ct) : ValueTask.CompletedTask;

   private void AddNowParam(NpgsqlParameterCollection parameters)
      => parameters.AddWithValue(
         "now",
         NpgsqlDbType.Bigint,
         _options.UseClientClock ? _timeProvider.GetUtcNow().UtcTicks : DBNull.Value);

   private static async ValueTask UnlockAndDisposeSafeAsync(NpgsqlConnection connection, LeaseMode mode, long advisoryKey)
   {
      var unlocked = false;

      try
      {
         if (connection.State == ConnectionState.Open)
         {
            var unlockSql = mode == LeaseMode.Read
               ? "SELECT pg_advisory_unlock_shared(@key);"
               : "SELECT pg_advisory_unlock(@key);";

            await using var cmd = new NpgsqlCommand(unlockSql, connection) { CommandTimeout = 5 };
            cmd.Parameters.AddWithValue("key", NpgsqlDbType.Bigint, advisoryKey);
            await cmd.ExecuteScalarAsync(CancellationToken.None).ConfigureAwait(false);
            unlocked = true;
         }
      }
      catch
      {
         // ignored
      }

      if (!unlocked && connection.State == ConnectionState.Open)
      {
         try
         {
            await using var terminate = new NpgsqlCommand("SELECT pg_terminate_backend(pg_backend_pid());", connection) { CommandTimeout = 5 };
            await terminate.ExecuteScalarAsync(CancellationToken.None).ConfigureAwait(false);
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
