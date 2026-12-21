using System.Globalization;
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

      var acquire = await _manager.AcquireAsync(
         arrivalResource,
         LeaseMode.Semaphore,
         ParticipantCount,
         new LeaseAcquireOptions(Ttl: leaseTtl, AcquireTimeout: timeout, AutoRenew: false),
         ct).ConfigureAwait(false);

      if (acquire.Failed)
      {
         return new(acquire.Error);
      }

      var arrivalHandle = acquire.Success;

      try
      {
         while (true)
         {
            var inspected = await _manager.InspectAsync(arrivalResource, ct).ConfigureAwait(false);

            if (inspected.Failed)
            {
               await arrivalHandle.DisposeAsync().ConfigureAwait(false);
               return new(inspected.Error);
            }

            if (inspected.Success.Count >= ParticipantCount)
            {
               _ = await _manager.TryAcquireAsync(
                  trippedResource,
                  LeaseMode.Read,
                  1,
                  new LeaseAcquireOptions(Ttl: leaseTtl, AutoRenew: false),
                  CancellationToken.None).ConfigureAwait(false);

               return new(arrivalHandle.FencingToken);
            }

            var tripped = await _manager.InspectAsync(trippedResource, ct).ConfigureAwait(false);

            if (tripped.IsSuccess && tripped.Success!.Count > 0)
            {
               return new(arrivalHandle.FencingToken);
            }

            var remainingTicks = deadlineTicks - _timeProvider.GetUtcNow().UtcTicks;

            if (remainingTicks <= 0)
            {
               await arrivalHandle.DisposeAsync().ConfigureAwait(false);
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
         await arrivalHandle.DisposeAsync().ConfigureAwait(false);
         throw;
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
