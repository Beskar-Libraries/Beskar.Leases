using System.Collections.Concurrent;
using System.Data;
using System.Globalization;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Memory.Results;
using Microsoft.Data.SqlClient;

namespace Beskar.Leases.SqlServer;

/// <summary>
/// Native SQL Server session-scoped application lock <see cref="ILeaseStore"/> powered by
/// <c>sp_getapplock</c> and <c>sp_releaseapplock</c> supporting <see cref="LeaseMode.Exclusive"/>
/// and <see cref="LeaseMode.Read"/> (Shared) locks with zero tables and automatic server cleanup on disconnect.
/// </summary>
public sealed class SqlServerAppLockLeaseStore : ILeaseStore
{
   private readonly string _connectionString;
   private readonly TimeProvider _timeProvider;
   private readonly ConcurrentDictionary<string, SqlServerAppLockHeldConnection> _held = [];
   private ulong _localToken;
   private int _disposed;

   /// <summary>Initializes a new <see cref="SqlServerAppLockLeaseStore"/>.</summary>
   public SqlServerAppLockLeaseStore(string connectionString, TimeProvider? timeProvider = null)
   {
      ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);

      _connectionString = connectionString;
      _timeProvider = timeProvider ?? TimeProvider.System;
   }

   /// <summary>Formats the bounded 255-character SQL Server <c>sp_getapplock</c> resource identifier.</summary>
   public static string FormatAppLockResourceName(LeaseResource resource)
   {
      var canonical = resource.ToCanonicalKey();
      return canonical.Length <= 255
         ? canonical
         : $"bsklse:{resource.ComputeHash64().ToString("x16", CultureInfo.InvariantCulture)}";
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

      var resourceName = FormatAppLockResourceName(request.Resource);
      var lockMode = request.Mode == LeaseMode.Read ? "Shared" : "Exclusive";
      SqlConnection? conn = null;

      try
      {
         conn = new SqlConnection(_connectionString);
         await conn.OpenAsync(ct).ConfigureAwait(false);

         await using var cmd = new SqlCommand("sp_getapplock", conn) { CommandType = CommandType.StoredProcedure };
         cmd.Parameters.Add("@Resource", SqlDbType.NVarChar, 255).Value = resourceName;
         cmd.Parameters.Add("@LockMode", SqlDbType.VarChar, 32).Value = lockMode;
         cmd.Parameters.Add("@LockOwner", SqlDbType.VarChar, 32).Value = "Session";
         cmd.Parameters.Add("@LockTimeout", SqlDbType.Int).Value = 0;

         var returnParam = cmd.Parameters.Add("@ReturnVal", SqlDbType.Int);
         returnParam.Direction = ParameterDirection.ReturnValue;

         await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
         var code = (int)returnParam.Value;

         if (code < 0)
         {
            await conn.DisposeAsync().ConfigureAwait(false);
            return new(LeaseError.AlreadyHeld(request.Resource));
         }

         var now = _timeProvider.GetUtcNow();
         var expires = AddTimeSpanSaturating(now, request.Ttl);
         var token = new FencingToken(Interlocked.Increment(ref _localToken));

         _held[request.LeaseId] = new SqlServerAppLockHeldConnection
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

         return new(new LeaseGrant(request.Resource, request.Mode, request.OwnerId, request.LeaseId, token, now, expires, 1, 1));
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         if (conn is not null)
         {
            await conn.DisposeAsync().ConfigureAwait(false);
         }

         return new(LeaseError.StoreUnavailable($"SQL Server sp_getapplock failed: {ex.Message}"));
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
         await using var ping = new SqlCommand("SELECT 1;", held.Connection);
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
         await using var cmd = new SqlCommand("sp_releaseapplock", held.Connection) { CommandType = CommandType.StoredProcedure };
         cmd.Parameters.Add("@Resource", SqlDbType.NVarChar, 255).Value = held.AppLockResourceName;
         cmd.Parameters.Add("@LockOwner", SqlDbType.VarChar, 32).Value = "Session";
         await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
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
         await using var upgradeCmd = new SqlCommand("sp_getapplock", held.Connection) { CommandType = CommandType.StoredProcedure };
         upgradeCmd.Parameters.Add("@Resource", SqlDbType.NVarChar, 255).Value = held.AppLockResourceName;
         upgradeCmd.Parameters.Add("@LockMode", SqlDbType.VarChar, 32).Value = "Exclusive";
         upgradeCmd.Parameters.Add("@LockOwner", SqlDbType.VarChar, 32).Value = "Session";
         upgradeCmd.Parameters.Add("@LockTimeout", SqlDbType.Int).Value = 0;
         var returnParam = upgradeCmd.Parameters.Add("@ReturnVal", SqlDbType.Int);
         returnParam.Direction = ParameterDirection.ReturnValue;

         await upgradeCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

         if ((int)returnParam.Value < 0)
         {
            return new(LeaseError.UpgradeBlocked(resource));
         }

         await using var releaseExtra = new SqlCommand("sp_releaseapplock", held.Connection) { CommandType = CommandType.StoredProcedure };
         releaseExtra.Parameters.Add("@Resource", SqlDbType.NVarChar, 255).Value = held.AppLockResourceName;
         releaseExtra.Parameters.Add("@LockOwner", SqlDbType.VarChar, 32).Value = "Session";
         await releaseExtra.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

         var newToken = new FencingToken(Interlocked.Increment(ref _localToken));
         var newExp = AddTimeSpanSaturating(_timeProvider.GetUtcNow(), ttl);
         held.Mode = LeaseMode.Exclusive;
         held.FencingToken = newToken;
         held.ExpiresAtUtc = newExp;

         return new(new LeaseGrant(resource, LeaseMode.Exclusive, held.OwnerId, leaseId, newToken, held.AcquiredAtUtc, newExp, 1, 1));
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"SQL Server sp_getapplock upgrade failed: {ex.Message}"));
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
         await using var releaseCmd = new SqlCommand("sp_releaseapplock", held.Connection) { CommandType = CommandType.StoredProcedure };
         releaseCmd.Parameters.Add("@Resource", SqlDbType.NVarChar, 255).Value = held.AppLockResourceName;
         releaseCmd.Parameters.Add("@LockOwner", SqlDbType.VarChar, 32).Value = "Session";
         await releaseCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

         await using var sharedCmd = new SqlCommand("sp_getapplock", held.Connection) { CommandType = CommandType.StoredProcedure };
         sharedCmd.Parameters.Add("@Resource", SqlDbType.NVarChar, 255).Value = held.AppLockResourceName;
         sharedCmd.Parameters.Add("@LockMode", SqlDbType.VarChar, 32).Value = "Shared";
         sharedCmd.Parameters.Add("@LockOwner", SqlDbType.VarChar, 32).Value = "Session";
         sharedCmd.Parameters.Add("@LockTimeout", SqlDbType.Int).Value = 0;
         var returnParam = sharedCmd.Parameters.Add("@ReturnVal", SqlDbType.Int);
         returnParam.Direction = ParameterDirection.ReturnValue;

         await sharedCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

         if ((int)returnParam.Value < 0)
         {
            _held.TryRemove(leaseId, out _);
            await held.Connection.DisposeAsync().ConfigureAwait(false);
            return new(LeaseError.LeaseLost(resource));
         }

         var newToken = new FencingToken(Interlocked.Increment(ref _localToken));
         var newExp = AddTimeSpanSaturating(_timeProvider.GetUtcNow(), ttl);
         held.Mode = LeaseMode.Read;
         held.FencingToken = newToken;
         held.ExpiresAtUtc = newExp;

         return new(new LeaseGrant(resource, LeaseMode.Read, held.OwnerId, leaseId, newToken, held.AcquiredAtUtc, newExp, 1, 1));
      }
      catch (Exception ex) when (ex is not OperationCanceledException)
      {
         return new(LeaseError.StoreUnavailable($"SQL Server sp_getapplock downgrade failed: {ex.Message}"));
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
   }

   private static DateTimeOffset AddTimeSpanSaturating(DateTimeOffset now, TimeSpan ttl)
   {
      var remaining = DateTimeOffset.MaxValue.UtcTicks - now.UtcTicks;
      return ttl.Ticks >= remaining ? DateTimeOffset.MaxValue : now.Add(ttl);
   }
}
