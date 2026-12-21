using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Memory.Results;

namespace Beskar.Leases.Execution;

/// <summary>
/// Default implementation of <see cref="ILeaderElection"/> backed by any <see cref="ILeaseManager"/>.
/// </summary>
public sealed class LeaderElectionRunner : ILeaderElection
{
   private readonly ILeaseManager _manager;
   private readonly LeaderElectionOptions _options;
   private readonly TimeProvider _timeProvider;
   private readonly CancellationTokenSource _disposeCts = new();
   private ILeaseHandle? _currentLease;
   private int _disposed;

   /// <summary>Initializes a new <see cref="LeaderElectionRunner"/>.</summary>
   public LeaderElectionRunner(
      ILeaseManager manager,
      LeaseResource resource,
      LeaderElectionOptions? options = null,
      TimeProvider? timeProvider = null)
   {
      ArgumentNullException.ThrowIfNull(manager);

      var resolvedOptions = options ?? new LeaderElectionOptions();

      if (resolvedOptions.LeaseDuration <= TimeSpan.Zero)
      {
         throw new ArgumentOutOfRangeException(nameof(options), "Leader election LeaseDuration must be strictly positive.");
      }

      if (resolvedOptions.RetryInterval <= TimeSpan.Zero)
      {
         throw new ArgumentOutOfRangeException(nameof(options), "Leader election RetryInterval must be strictly positive.");
      }

      _manager = manager;
      Resource = resource;
      _options = resolvedOptions;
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

      if (Volatile.Read(ref _disposed) != 0 || ct.IsCancellationRequested)
      {
         return;
      }

      using var runCts = CancellationTokenSource.CreateLinkedTokenSource(ct, _disposeCts.Token);
      var runToken = runCts.Token;

      var acquireOptions = new LeaseAcquireOptions(
         Ttl: _options.LeaseDuration,
         AcquireTimeout: _options.RetryInterval,
         AutoRenew: true,
         Metadata: _options.Metadata);

      while (!runToken.IsCancellationRequested && Volatile.Read(ref _disposed) == 0)
      {
         Result<ILeaseHandle, LeaseError> acquire;

         try
         {
            acquire = await _manager.AcquireAsync(Resource, LeaseMode.Exclusive, 1, acquireOptions, runToken).ConfigureAwait(false);
         }
         catch (OperationCanceledException) when (runToken.IsCancellationRequested)
         {
            return;
         }

         if (acquire.Failed)
         {
            if (acquire.Error.Code is LeaseErrorCode.StoreDisposed
               or LeaseErrorCode.InvalidResource
               or LeaseErrorCode.InvalidOptions
               or LeaseErrorCode.InvalidOwner)
            {
               return;
            }

            if (acquire.Error.Code != LeaseErrorCode.Timeout && acquire.Error.Code != LeaseErrorCode.AlreadyHeld)
            {
               try
               {
                  await Task.Delay(_options.RetryInterval, _timeProvider, runToken).ConfigureAwait(false);
               }
               catch (OperationCanceledException) when (runToken.IsCancellationRequested)
               {
                  return;
               }
            }

            continue;
         }

         var lease = acquire.Success;

         if (runToken.IsCancellationRequested || Volatile.Read(ref _disposed) != 0)
         {
            await lease.DisposeAsync().ConfigureAwait(false);
            return;
         }

         Volatile.Write(ref _currentLease, lease);

         if (_manager is LeaseManager concreteManager)
         {
            concreteManager.EmitEvent(LeaseEventKind.LeaderElected, Resource, LeaseMode.Exclusive, lease.FencingToken, TimeSpan.Zero, null);
         }

         using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(runToken, lease.LostToken);

         try
         {
            await onLeading(lease, linkedCts.Token).ConfigureAwait(false);
         }
         catch (OperationCanceledException) when (linkedCts.IsCancellationRequested)
         {
            // ignored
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
      if (Interlocked.Exchange(ref _disposed, 1) != 0)
      {
         return;
      }

      try
      {
         await _disposeCts.CancelAsync().ConfigureAwait(false);
      }
      catch (ObjectDisposedException)
      {
         // ignored
      }

      var active = Interlocked.Exchange(ref _currentLease, null);

      if (active is not null)
      {
         await active.DisposeAsync().ConfigureAwait(false);
      }
   }
}
