using System.Collections.Concurrent;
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
/// <c>pg_try_advisory_lock</c> / <c>pg_try_advisory_lock_shared</c> with zero tables, in-place
/// upgrade/downgrade, and automatic lock release by PostgreSQL if the holding node's connection drops.
/// </summary>
public sealed class PostgresAdvisoryLeaseStore : ILeaseStore
{
   private readonly NpgsqlDataSource _dataSource;
   private readonly bool _ownsDataSource;
   private readonly TimeProvider _timeProvider;
   private readonly ConcurrentDictionary<string, PostgresAdvisoryHeldConnection> _held = [];
   private ulong _localToken;
   private int _disposed;

   /// <summary>Initializes a new <see cref="PostgresAdvisoryLeaseStore"/>.</summary>
   public PostgresAdvisoryLeaseStore(PostgreSqlLeaseStoreOptions options, TimeProvider? timeProvider = null)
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

      _timeProvider = timeProvider ?? TimeProvider.System;
   }

   /// <summary>Computes the deterministic 64-bit signed PostgreSQL advisory lock key for <paramref name="resource"/>.</summary>
   public static long ComputeAdvisoryKey(LeaseResource resource)
      => unchecked((long)resource.ComputeHash64());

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

      var advisoryKey = ComputeAdvisoryKey(request.Resource);
      var lockSql = request.Mode == LeaseMode.Read
         ? "SELECT pg_try_advisory_lock_shared(@key);"
         : "SELECT pg_try_advisory_lock(@key);";

      NpgsqlConnection? conn = null;

      try
      {
         conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
         await using var cmd = new NpgsqlCommand(lockSql, conn);
         cmd.Parameters.AddWithValue("key", NpgsqlDbType.Bigint, advisoryKey);

         var acquired = (bool)(await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false) ?? false);

         if (!acquired)
         {
            await conn.DisposeAsync().ConfigureAwait(false);
            return new(LeaseError.AlreadyHeld(request.Resource));
         }

         var now = _timeProvider.GetUtcNow();
         var expires = AddTimeSpanSaturating(now, request.Ttl);
         var token = new FencingToken(Interlocked.Increment(ref _localToken));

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

         _held[request.LeaseId] = held;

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
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         if (conn is not null)
         {
            await conn.DisposeAsync().ConfigureAwait(false);
         }

         return new(LeaseError.StoreUnavailable($"PostgreSQL advisory lock failed: {ex.Message}"));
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

      if (!_held.TryGetValue(leaseId, out var held) || held.FencingToken != fencingToken || held.Resource != resource)
      {
         return new(LeaseError.LeaseLost(resource));
      }

      try
      {
         await using var ping = new NpgsqlCommand("SELECT 1;", held.Connection);
         await ping.ExecuteScalarAsync(ct).ConfigureAwait(false);

         var newExp = AddTimeSpanSaturating(_timeProvider.GetUtcNow(), ttl);
         held.ExpiresAtUtc = newExp;
         return new(newExp);
      }
      catch
      {
         await ReleaseAsync(resource, leaseId, fencingToken, CancellationToken.None).ConfigureAwait(false);
         return new(LeaseError.LeaseLost(resource));
      }
   }

   /// <inheritdoc />
   public async ValueTask<VoidResult<LeaseError>> ReleaseAsync(
      LeaseResource resource,
      string leaseId,
      FencingToken fencingToken,
      CancellationToken ct = default)
   {
      if (!_held.TryRemove(leaseId, out var held))
      {
         return Volatile.Read(ref _disposed) != 0
            ? new(LeaseError.StoreDisposed())
            : new(LeaseError.LeaseLost(resource));
      }

      if (held.FencingToken != fencingToken || held.Resource != resource)
      {
         _held.TryAdd(leaseId, held);
         return new(LeaseError.LeaseLost(resource));
      }

      try
      {
         var unlockSql = held.Mode == LeaseMode.Read
            ? "SELECT pg_advisory_unlock_shared(@key);"
            : "SELECT pg_advisory_unlock(@key);";

         await using var cmd = new NpgsqlCommand(unlockSql, held.Connection);
         cmd.Parameters.AddWithValue("key", NpgsqlDbType.Bigint, held.AdvisoryKey);
         await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
      }
      catch
      {
      }
      finally
      {
         await held.Connection.DisposeAsync().ConfigureAwait(false);
      }

      return new();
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

      if (!_held.TryGetValue(leaseId, out var held) || held.FencingToken != fencingToken || held.Resource != resource)
      {
         return new(LeaseError.LeaseLost(resource));
      }

      if (held.Mode != LeaseMode.Read)
      {
         return new(LeaseError.InvalidModeTransition("Only active Read leases can be upgraded to Exclusive."));
      }

      try
      {
         await using var upgradeCmd = new NpgsqlCommand("SELECT pg_try_advisory_lock(@key);", held.Connection);
         upgradeCmd.Parameters.AddWithValue("key", NpgsqlDbType.Bigint, held.AdvisoryKey);
         var acquired = (bool)(await upgradeCmd.ExecuteScalarAsync(ct).ConfigureAwait(false) ?? false);

         if (!acquired)
         {
            return new(LeaseError.UpgradeBlocked(resource));
         }

         await using var dropSharedCmd = new NpgsqlCommand("SELECT pg_advisory_unlock_shared(@key);", held.Connection);
         dropSharedCmd.Parameters.AddWithValue("key", NpgsqlDbType.Bigint, held.AdvisoryKey);
         await dropSharedCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);

         var newToken = new FencingToken(Interlocked.Increment(ref _localToken));
         var newExp = AddTimeSpanSaturating(_timeProvider.GetUtcNow(), ttl);
         held.Mode = LeaseMode.Exclusive;
         held.FencingToken = newToken;
         held.ExpiresAtUtc = newExp;

         return new(new LeaseGrant(resource, LeaseMode.Exclusive, held.OwnerId, leaseId, newToken, held.AcquiredAtUtc, newExp, 1, 1));
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"PostgreSQL advisory upgrade failed: {ex.Message}"));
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

      if (!_held.TryGetValue(leaseId, out var held) || held.FencingToken != fencingToken || held.Resource != resource)
      {
         return new(LeaseError.LeaseLost(resource));
      }

      if (held.Mode != LeaseMode.Exclusive)
      {
         return new(LeaseError.InvalidModeTransition("Only active Exclusive leases can be downgraded to Read."));
      }

      try
      {
         await using var sharedCmd = new NpgsqlCommand("SELECT pg_try_advisory_lock_shared(@key);", held.Connection);
         sharedCmd.Parameters.AddWithValue("key", NpgsqlDbType.Bigint, held.AdvisoryKey);
         var acquired = (bool)(await sharedCmd.ExecuteScalarAsync(ct).ConfigureAwait(false) ?? false);

         if (!acquired)
         {
            return new(LeaseError.LeaseLost(resource));
         }

         await using var dropExclCmd = new NpgsqlCommand("SELECT pg_advisory_unlock(@key);", held.Connection);
         dropExclCmd.Parameters.AddWithValue("key", NpgsqlDbType.Bigint, held.AdvisoryKey);
         await dropExclCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);

         var newToken = new FencingToken(Interlocked.Increment(ref _localToken));
         var newExp = AddTimeSpanSaturating(_timeProvider.GetUtcNow(), ttl);
         held.Mode = LeaseMode.Read;
         held.FencingToken = newToken;
         held.ExpiresAtUtc = newExp;

         return new(new LeaseGrant(resource, LeaseMode.Read, held.OwnerId, leaseId, newToken, held.AcquiredAtUtc, newExp, 1, 1));
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"PostgreSQL advisory downgrade failed: {ex.Message}"));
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
            var released = await ReleaseAsync(resource, pair.Key, pair.Value.FencingToken, ct).ConfigureAwait(false);

            if (released.IsSuccess)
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
            var released = await ReleaseAsync(pair.Value.Resource, pair.Key, pair.Value.FencingToken, ct).ConfigureAwait(false);

            if (released.IsSuccess)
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
         await ReleaseAsync(pair.Value.Resource, pair.Key, pair.Value.FencingToken, CancellationToken.None).ConfigureAwait(false);
      }

      if (_ownsDataSource)
      {
         await _dataSource.DisposeAsync().ConfigureAwait(false);
      }
   }

   private static DateTimeOffset AddTimeSpanSaturating(DateTimeOffset now, TimeSpan ttl)
   {
      var remaining = DateTimeOffset.MaxValue.UtcTicks - now.UtcTicks;
      return ttl.Ticks >= remaining ? DateTimeOffset.MaxValue : now.Add(ttl);
   }
}
