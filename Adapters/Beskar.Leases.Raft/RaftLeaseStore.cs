using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Memory.Results;
using Beskar.Networking.Raft;
using Beskar.Networking.Raft.Enums;

namespace Beskar.Leases.Raft;

/// <summary>
/// Linearizable, strongly-consistent cluster <see cref="IWaitableLeaseStore"/> backed by <see cref="RaftNode"/>
/// and <see cref="RaftLeaseStateMachine"/>. Survives leader crashes with monotonic fencing-token continuity.
/// </summary>
public sealed class RaftLeaseStore : IWaitableLeaseStore
{
   private readonly RaftNode _node;
   private readonly RaftLeaseStateMachine _stateMachine;
   private readonly TimeProvider _timeProvider;
   private int _disposed;

   /// <summary>Initializes a new <see cref="RaftLeaseStore"/>.</summary>
   public RaftLeaseStore(
      RaftNode node,
      RaftLeaseStateMachine stateMachine,
      TimeProvider? timeProvider = null)
   {
      ArgumentNullException.ThrowIfNull(node);
      ArgumentNullException.ThrowIfNull(stateMachine);

      _node = node;
      _stateMachine = stateMachine;
      _timeProvider = timeProvider ?? TimeProvider.System;
   }

   /// <summary>Gets a value indicating whether the underlying Raft node is currently cluster leader.</summary>
   public bool IsLeader => _node.Role == RaftRole.Leader;

   /// <summary>Gets the identifier of the current Raft cluster leader, if known.</summary>
   public string? LeaderId => _node.LeaderId;

   /// <summary>Gets the current Raft term.</summary>
   public ulong CurrentTerm => _node.CurrentTerm;

   /// <summary>Gets the highest Raft log index applied to the local state machine.</summary>
   public ulong LastAppliedIndex => _stateMachine.LastAppliedIndex;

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

      if (!IsLeader)
      {
         return new(LeaseError.NotLeader(LeaderId));
      }

      var cmd = RaftLeaseWireProtocol.EncodeAcquire(request, _timeProvider.GetUtcNow().UtcTicks);

      try
      {
         var reply = await _node.ProposeAsync(cmd, ct).ConfigureAwait(false);
         return RaftLeaseWireProtocol.DecodeGrantReply(reply.Span);
      }
      catch (OperationCanceledException) when (ct.IsCancellationRequested)
      {
         throw;
      }
      catch (Exception ex)
      {
         if (ct.IsCancellationRequested)
         {
            throw new OperationCanceledException(ct);
         }

         if (Volatile.Read(ref _disposed) != 0)
         {
            return new(LeaseError.StoreDisposed());
         }

         if (!IsLeader)
         {
            return new(LeaseError.NotLeader(LeaderId));
         }

         return new(LeaseError.StoreUnavailable($"Raft lease acquire proposal failed: {ex.Message}"));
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

      if (!IsLeader)
      {
         return new(LeaseError.NotLeader(LeaderId));
      }

      var cmd = RaftLeaseWireProtocol.EncodeRenew(resource, leaseId, fencingToken, ttl, _timeProvider.GetUtcNow().UtcTicks);

      try
      {
         var reply = await _node.ProposeAsync(cmd, ct).ConfigureAwait(false);
         var decoded = RaftLeaseWireProtocol.DecodeLongReply(reply.Span);

         if (decoded.Failed)
         {
            return new(decoded.Error);
         }

         return LeaseValidation.IsValidUtcTicks(decoded.Success)
            ? new(new DateTimeOffset(decoded.Success, TimeSpan.Zero))
            : new(LeaseError.CorruptedData("Raft lease renew reply contained out-of-range UTC ticks."));
      }
      catch (OperationCanceledException) when (ct.IsCancellationRequested)
      {
         throw;
      }
      catch (Exception ex)
      {
         if (ct.IsCancellationRequested)
         {
            throw new OperationCanceledException(ct);
         }

         if (Volatile.Read(ref _disposed) != 0)
         {
            return new(LeaseError.StoreDisposed());
         }

         if (!IsLeader)
         {
            return new(LeaseError.NotLeader(LeaderId));
         }

         return new(LeaseError.StoreUnavailable($"Raft lease renew proposal failed: {ex.Message}"));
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

      if (!IsLeader)
      {
         return new(LeaseError.NotLeader(LeaderId));
      }

      var cmd = RaftLeaseWireProtocol.EncodeRelease(resource, leaseId, fencingToken, _timeProvider.GetUtcNow().UtcTicks);

      try
      {
         var reply = await _node.ProposeAsync(cmd, ct).ConfigureAwait(false);
         return RaftLeaseWireProtocol.DecodeVoidReply(reply.Span);
      }
      catch (OperationCanceledException) when (ct.IsCancellationRequested)
      {
         throw;
      }
      catch (Exception ex)
      {
         if (ct.IsCancellationRequested)
         {
            throw new OperationCanceledException(ct);
         }

         if (Volatile.Read(ref _disposed) != 0)
         {
            return new(LeaseError.StoreDisposed());
         }

         if (!IsLeader)
         {
            return new(LeaseError.NotLeader(LeaderId));
         }

         return new(LeaseError.StoreUnavailable($"Raft lease release proposal failed: {ex.Message}"));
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

      if (!IsLeader)
      {
         return new(LeaseError.NotLeader(LeaderId));
      }

      var cmd = RaftLeaseWireProtocol.EncodeUpgrade(resource, leaseId, fencingToken, ttl, _timeProvider.GetUtcNow().UtcTicks);

      try
      {
         var reply = await _node.ProposeAsync(cmd, ct).ConfigureAwait(false);
         return RaftLeaseWireProtocol.DecodeGrantReply(reply.Span);
      }
      catch (OperationCanceledException) when (ct.IsCancellationRequested)
      {
         throw;
      }
      catch (Exception ex)
      {
         if (ct.IsCancellationRequested)
         {
            throw new OperationCanceledException(ct);
         }

         if (Volatile.Read(ref _disposed) != 0)
         {
            return new(LeaseError.StoreDisposed());
         }

         if (!IsLeader)
         {
            return new(LeaseError.NotLeader(LeaderId));
         }

         return new(LeaseError.StoreUnavailable($"Raft lease upgrade proposal failed: {ex.Message}"));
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

      if (!IsLeader)
      {
         return new(LeaseError.NotLeader(LeaderId));
      }

      var cmd = RaftLeaseWireProtocol.EncodeDowngrade(resource, leaseId, fencingToken, ttl, _timeProvider.GetUtcNow().UtcTicks);

      try
      {
         var reply = await _node.ProposeAsync(cmd, ct).ConfigureAwait(false);
         return RaftLeaseWireProtocol.DecodeGrantReply(reply.Span);
      }
      catch (OperationCanceledException) when (ct.IsCancellationRequested)
      {
         throw;
      }
      catch (Exception ex)
      {
         if (ct.IsCancellationRequested)
         {
            throw new OperationCanceledException(ct);
         }

         if (Volatile.Read(ref _disposed) != 0)
         {
            return new(LeaseError.StoreDisposed());
         }

         if (!IsLeader)
         {
            return new(LeaseError.NotLeader(LeaderId));
         }

         return new(LeaseError.StoreUnavailable($"Raft lease downgrade proposal failed: {ex.Message}"));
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

      if (!IsLeader)
      {
         return new(LeaseError.NotLeader(LeaderId));
      }

      var cmd = RaftLeaseWireProtocol.EncodeForceRevoke(resource, leaseId, _timeProvider.GetUtcNow().UtcTicks);

      try
      {
         var reply = await _node.ProposeAsync(cmd, ct).ConfigureAwait(false);
         var decoded = RaftLeaseWireProtocol.DecodeLongReply(reply.Span);

         if (decoded.Failed)
         {
            return new(decoded.Error);
         }

         return decoded.Success is >= 0 and <= int.MaxValue
            ? new((int)decoded.Success)
            : new(LeaseError.CorruptedData("Raft force revoke reply contained an out-of-range count."));
      }
      catch (OperationCanceledException) when (ct.IsCancellationRequested)
      {
         throw;
      }
      catch (Exception ex)
      {
         if (ct.IsCancellationRequested)
         {
            throw new OperationCanceledException(ct);
         }

         if (Volatile.Read(ref _disposed) != 0)
         {
            return new(LeaseError.StoreDisposed());
         }

         if (!IsLeader)
         {
            return new(LeaseError.NotLeader(LeaderId));
         }

         return new(LeaseError.StoreUnavailable($"Raft force revoke proposal failed: {ex.Message}"));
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

      if (!IsLeader)
      {
         return new(LeaseError.NotLeader(LeaderId));
      }

      var cmd = RaftLeaseWireProtocol.EncodeRevokeByOwner(ownerId, _timeProvider.GetUtcNow().UtcTicks);

      try
      {
         var reply = await _node.ProposeAsync(cmd, ct).ConfigureAwait(false);
         return RaftLeaseWireProtocol.DecodeResourcesReply(reply.Span);
      }
      catch (OperationCanceledException) when (ct.IsCancellationRequested)
      {
         throw;
      }
      catch (Exception ex)
      {
         if (ct.IsCancellationRequested)
         {
            throw new OperationCanceledException(ct);
         }

         if (Volatile.Read(ref _disposed) != 0)
         {
            return new(LeaseError.StoreDisposed());
         }

         if (!IsLeader)
         {
            return new(LeaseError.NotLeader(LeaderId));
         }

         return new(LeaseError.StoreUnavailable($"Raft revoke-by-owner proposal failed: {ex.Message}"));
      }
   }

   /// <inheritdoc />
   /// <remarks>Reads reflect the local applied Raft state machine and do not perform a quorum read barrier.</remarks>
   public ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> InspectAsync(
      LeaseResource resource,
      CancellationToken ct = default)
      => Volatile.Read(ref _disposed) != 0
         ? ValueTask.FromResult<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>>(new(LeaseError.StoreDisposed()))
         : _stateMachine.LocalStore.InspectAsync(resource, ct);

   /// <inheritdoc />
   /// <remarks>Reads reflect the local applied Raft state machine and do not perform a quorum read barrier.</remarks>
   public ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> ListActiveAsync(
      LeaseResourceKind? kindFilter = null,
      string? scopePrefix = null,
      CancellationToken ct = default)
      => Volatile.Read(ref _disposed) != 0
         ? ValueTask.FromResult<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>>(new(LeaseError.StoreDisposed()))
         : _stateMachine.LocalStore.ListActiveAsync(kindFilter, scopePrefix, ct);

   /// <inheritdoc />
   /// <remarks>Reads reflect the local applied Raft state machine and do not perform a quorum read barrier.</remarks>
   public ValueTask<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>> ListByOwnerAsync(
      string ownerId,
      CancellationToken ct = default)
      => Volatile.Read(ref _disposed) != 0
         ? ValueTask.FromResult<Result<IReadOnlyList<LeaseSnapshot>, LeaseError>>(new(LeaseError.StoreDisposed()))
         : _stateMachine.LocalStore.ListByOwnerAsync(ownerId, ct);

   /// <inheritdoc />
   public async ValueTask<Result<int, LeaseError>> PurgeExpiredAsync(CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return new(LeaseError.StoreDisposed());
      }

      if (!IsLeader)
      {
         return new(LeaseError.NotLeader(LeaderId));
      }

      var cmd = RaftLeaseWireProtocol.EncodePurge(_timeProvider.GetUtcNow().UtcTicks);

      try
      {
         var reply = await _node.ProposeAsync(cmd, ct).ConfigureAwait(false);
         var decoded = RaftLeaseWireProtocol.DecodeLongReply(reply.Span);

         if (decoded.Failed)
         {
            return new(decoded.Error);
         }

         return decoded.Success is >= 0 and <= int.MaxValue
            ? new((int)decoded.Success)
            : new(LeaseError.CorruptedData("Raft purge reply contained an out-of-range count."));
      }
      catch (OperationCanceledException) when (ct.IsCancellationRequested)
      {
         throw;
      }
      catch (Exception ex)
      {
         if (ct.IsCancellationRequested)
         {
            throw new OperationCanceledException(ct);
         }

         if (Volatile.Read(ref _disposed) != 0)
         {
            return new(LeaseError.StoreDisposed());
         }

         if (!IsLeader)
         {
            return new(LeaseError.NotLeader(LeaderId));
         }

         return new(LeaseError.StoreUnavailable($"Raft purge proposal failed: {ex.Message}"));
      }
   }

   /// <inheritdoc />
   public ValueTask<bool> WaitForReleaseAsync(
      LeaseResource resource,
      TimeSpan timeout,
      LeaseMode requestedMode = LeaseMode.Exclusive,
      CancellationToken ct = default)
      => Volatile.Read(ref _disposed) != 0
         ? ValueTask.FromResult(false)
         : _stateMachine.LocalStore.WaitForReleaseAsync(resource, timeout, requestedMode, ct);

   /// <inheritdoc />
   public ValueTask DisposeAsync()
   {
      Interlocked.Exchange(ref _disposed, 1);
      return ValueTask.CompletedTask;
   }
}
