using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;

namespace Beskar.Leases.Execution;

/// <summary>
/// Default implementation of <see cref="ILeaderElection"/> backed by any <see cref="ILeaseManager"/>.
/// </summary>
public sealed class LeaderElectionRunner : ILeaderElection
{
   private readonly ILeaseManager _manager;
   private readonly LeaderElectionOptions _options;
   private readonly TimeProvider _timeProvider;
   private ILeaseHandle? _currentLease;

   /// <summary>Initializes a new <see cref="LeaderElectionRunner"/>.</summary>
   public LeaderElectionRunner(
      ILeaseManager manager,
      LeaseResource resource,
      LeaderElectionOptions? options = null,
      TimeProvider? timeProvider = null)
   {
      ArgumentNullException.ThrowIfNull(manager);

      _manager = manager;
      Resource = resource;
      _options = options ?? new LeaderElectionOptions();
      _timeProvider = timeProvider ?? (manager is LeaseManager concrete ? concrete.TimeProvider : TimeProvider.System);
   }

   /// <inheritdoc />
   public LeaseResource Resource { get; }

   /// <inheritdoc />
   public bool IsLeader => Volatile.Read(ref _currentLease) is { IsLost: false };

   /// <inheritdoc />
   public ILeaseHandle? CurrentLease => Volatile.Read(ref _currentLease);

   /// <inheritdoc />
   public async Task RunWhileLeaderAsync(
      Func<ILeaseHandle, CancellationToken, Task> onLeading,
      CancellationToken ct = default)
   {
      ArgumentNullException.ThrowIfNull(onLeading);

      var acquireOptions = new LeaseAcquireOptions(
         Ttl: _options.LeaseDuration,
         AcquireTimeout: _options.RetryInterval,
         AutoRenew: true,
         Metadata: _options.Metadata);

      while (!ct.IsCancellationRequested)
      {
         var acquire = await _manager.AcquireAsync(Resource, LeaseMode.Exclusive, 1, acquireOptions, ct).ConfigureAwait(false);

         if (acquire.Failed)
         {
            if (acquire.Error.Code == LeaseErrorCode.StoreDisposed)
            {
               return;
            }

            if (acquire.Error.Code != LeaseErrorCode.Timeout && acquire.Error.Code != LeaseErrorCode.AlreadyHeld)
            {
               await Task.Delay(_options.RetryInterval, _timeProvider, ct).ConfigureAwait(false);
            }

            continue;
         }

         var lease = acquire.Success;
         Volatile.Write(ref _currentLease, lease);

         if (_manager is LeaseManager concreteManager)
         {
            concreteManager.EmitEvent(LeaseEventKind.LeaderElected, Resource, LeaseMode.Exclusive, lease.FencingToken, TimeSpan.Zero, null);
         }

         using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(ct, lease.LostToken);

         try
         {
            await onLeading(lease, linkedCts.Token).ConfigureAwait(false);
         }
         catch (OperationCanceledException) when (linkedCts.IsCancellationRequested)
         {
         }
         finally
         {
            Volatile.Write(ref _currentLease, null);
            await lease.DisposeAsync().ConfigureAwait(false);

            if (_manager is LeaseManager managerAfter)
            {
               managerAfter.EmitEvent(LeaseEventKind.LeaderSteppedDown, Resource, LeaseMode.Exclusive, lease.FencingToken, TimeSpan.Zero, null);
            }
         }
      }
   }

   /// <inheritdoc />
   public async ValueTask DisposeAsync()
   {
      var active = Interlocked.Exchange(ref _currentLease, null);

      if (active is not null)
      {
         await active.DisposeAsync().ConfigureAwait(false);
      }
   }
}
