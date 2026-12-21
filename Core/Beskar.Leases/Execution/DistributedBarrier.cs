using System.Globalization;
using System.Security.Cryptography;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Memory.Results;

namespace Beskar.Leases.Execution;

/// <summary>
/// Default <see cref="IDistributedBarrier"/> built on <see cref="ILeaseManager"/> counting semaphores
/// and inspection, working identically across InMemory, SQLite, PostgreSQL, SQL Server, Raft, and MQTT backends.
/// </summary>
public sealed class DistributedBarrier : IDistributedBarrier
{
   private const string ScopePrefix = "barrier.";

   private readonly ILeaseManager _manager;
   private readonly TimeProvider _timeProvider;
   private readonly TimeSpan _pollInterval;

   /// <summary>Initializes a new <see cref="DistributedBarrier"/>.</summary>
   public DistributedBarrier(
      ILeaseManager manager,
      string name,
      int participantCount,
      TimeSpan? pollInterval = null,
      TimeProvider? timeProvider = null)
   {
      ArgumentNullException.ThrowIfNull(manager);
      ArgumentException.ThrowIfNullOrWhiteSpace(name);

      var scopeValidation = LeaseValidation.ValidateResource(LeaseResource.Custom($"{ScopePrefix}{name}", "phase.0.arrivals"));

      if (scopeValidation.Failed)
      {
         throw new ArgumentException(scopeValidation.Error.Message, nameof(name));
      }

      if (participantCount < 1)
      {
         throw new ArgumentOutOfRangeException(nameof(participantCount), "Barrier participant count must be at least 1.");
      }

      _manager = manager;
      Name = name;
      ParticipantCount = participantCount;
      _pollInterval = pollInterval is { Ticks: > 0 } interval ? interval : TimeSpan.FromMilliseconds(10);
      _timeProvider = timeProvider ?? (manager is LeaseManager concrete ? concrete.TimeProvider : TimeProvider.System);
   }

   /// <inheritdoc />
   public string Name { get; }

   /// <inheritdoc />
   public int ParticipantCount { get; }

   /// <inheritdoc />
   public async ValueTask<Result<FencingToken, LeaseError>> ArriveAndWaitAsync(
      int phase,
      TimeSpan timeout,
      CancellationToken ct = default)
   {
      ct.ThrowIfCancellationRequested();

      if (timeout <= TimeSpan.Zero)
      {
         return new(LeaseError.InvalidOptions("Barrier wait timeout must be strictly positive."));
      }

      var phaseKey = phase.ToString(CultureInfo.InvariantCulture);
      var scope = $"{ScopePrefix}{Name}";
      var arrivalResource = LeaseResource.Custom(scope, $"phase.{phaseKey}.arrivals");
      var trippedResource = LeaseResource.Custom(scope, $"phase.{phaseKey}.tripped");
      var leaseTtl = AddTimeSpanSaturating(timeout, TimeSpan.FromSeconds(10));
      var deadlineTicks = AddTicksSaturating(_timeProvider.GetUtcNow().UtcTicks, timeout.Ticks);

      var acquire = await AcquireArrivalSlotAsync(arrivalResource, leaseTtl, deadlineTicks, ct).ConfigureAwait(false);

      if (acquire.Failed)
      {
         return new(acquire.Error);
      }

      var arrivalGrant = acquire.Success;

      try
      {
         while (true)
         {
            ct.ThrowIfCancellationRequested();

            var inspected = await _manager.Store.InspectAsync(arrivalResource, ct).ConfigureAwait(false);

            if (inspected.Failed)
            {
               await ReleaseArrivalSlotQuietlyAsync(arrivalGrant).ConfigureAwait(false);
               return new(inspected.Error);
            }

            if (inspected.Success.Count >= ParticipantCount)
            {
               var trippedLeaseId = RandomNumberGenerator.GetHexString(32, lowercase: true);
               var trippedReq = new LeaseAcquireRequest(
                  trippedResource,
                  LeaseMode.Read,
                  _manager.OwnerId,
                  trippedLeaseId,
                  leaseTtl,
                  MaxConcurrency: 1);

               _ = await _manager.Store.TryAcquireAsync(trippedReq, CancellationToken.None).ConfigureAwait(false);
               return new(arrivalGrant.FencingToken);
            }

            var tripped = await _manager.Store.InspectAsync(trippedResource, ct).ConfigureAwait(false);

            if (tripped.IsSuccess && tripped.Success!.Count > 0)
            {
               return new(arrivalGrant.FencingToken);
            }

            var remainingTicks = deadlineTicks - _timeProvider.GetUtcNow().UtcTicks;

            if (remainingTicks <= 0)
            {
               await ReleaseArrivalSlotQuietlyAsync(arrivalGrant).ConfigureAwait(false);
               return new(LeaseError.Timeout(arrivalResource));
            }

            var sleepTicks = Math.Min(remainingTicks, _pollInterval.Ticks);

            if (sleepTicks > 0)
            {
               await Task.Delay(TimeSpan.FromTicks(sleepTicks), _timeProvider, ct).ConfigureAwait(false);
            }
         }
      }
      catch
      {
         await ReleaseArrivalSlotQuietlyAsync(arrivalGrant).ConfigureAwait(false);
         throw;
      }
   }

   private async ValueTask<Result<LeaseGrant, LeaseError>> AcquireArrivalSlotAsync(
      LeaseResource arrivalResource,
      TimeSpan leaseTtl,
      long deadlineTicks,
      CancellationToken ct)
   {
      while (true)
      {
         ct.ThrowIfCancellationRequested();

         var leaseId = RandomNumberGenerator.GetHexString(32, lowercase: true);
         var req = new LeaseAcquireRequest(
            arrivalResource,
            LeaseMode.Semaphore,
            _manager.OwnerId,
            leaseId,
            leaseTtl,
            ParticipantCount);

         var attempt = await _manager.Store.TryAcquireAsync(req, ct).ConfigureAwait(false);

         if (attempt.IsSuccess || attempt.Error.Code != LeaseErrorCode.AlreadyHeld)
         {
            return attempt;
         }

         var remainingTicks = deadlineTicks - _timeProvider.GetUtcNow().UtcTicks;

         if (remainingTicks <= 0)
         {
            return new(LeaseError.Timeout(arrivalResource));
         }

         var sleepTicks = Math.Min(remainingTicks, _pollInterval.Ticks);

         if (sleepTicks > 0)
         {
            await Task.Delay(TimeSpan.FromTicks(sleepTicks), _timeProvider, ct).ConfigureAwait(false);
         }
      }
   }

   private async ValueTask ReleaseArrivalSlotQuietlyAsync(LeaseGrant arrivalGrant)
   {
      try
      {
         await _manager.Store.ReleaseAsync(
            arrivalGrant.Resource,
            arrivalGrant.LeaseId,
            arrivalGrant.FencingToken,
            CancellationToken.None).ConfigureAwait(false);
      }
      catch
      {
         // ignored
      }
   }

   private static TimeSpan AddTimeSpanSaturating(TimeSpan baseDuration, TimeSpan extra)
      => extra.Ticks >= TimeSpan.MaxValue.Ticks - baseDuration.Ticks
         ? TimeSpan.MaxValue
         : baseDuration + extra;

   private static long AddTicksSaturating(long nowTicks, long deltaTicks)
   {
      var maxTicks = DateTimeOffset.MaxValue.UtcTicks;
      return deltaTicks >= maxTicks - nowTicks ? maxTicks : nowTicks + deltaTicks;
   }
}
