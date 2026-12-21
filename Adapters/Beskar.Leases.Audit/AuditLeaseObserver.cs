using System.Globalization;
using System.Threading.Channels;
using Beskar.Audit.Contracts.Enums;
using Beskar.Audit.Contracts.Interfaces;
using Beskar.Audit.Contracts.Primitives;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;

namespace Beskar.Leases.Audit;

/// <summary>
/// Non-blocking <see cref="ILeaseObserver"/> bridging <c>Beskar.Leases</c> lifecycle, revocation,
/// leadership failover, and mode-transition events into a tamper-evident <see cref="IAuditRecorder"/>
/// pipeline via a bounded dispatch queue with a reserved critical-event overflow channel, deterministic <see cref="FlushAsync"/>, and graceful shutdown draining.
/// </summary>
public sealed class AuditLeaseObserver : ILeaseObserver, IAsyncDisposable, IDisposable
{
   private readonly IAuditRecorder _auditRecorder;
   private readonly LeaseAuditOptions _options;
   private readonly Channel<LeaseAuditWorkItem> _channel;
   private readonly Channel<LeaseAuditWorkItem> _criticalChannel;
   private readonly SemaphoreSlim _itemAvailable = new(0, 1);
   private readonly Task _drainTask;
   private long _totalRecorded;
   private long _totalDropped;
   private long _totalFailed;
   private int _signalPending;
   private int _disposed;

   /// <summary>Initializes a new <see cref="AuditLeaseObserver"/>.</summary>
   public AuditLeaseObserver(
      IAuditRecorder auditRecorder,
      LeaseAuditOptions? options = null)
   {
      ArgumentNullException.ThrowIfNull(auditRecorder);

      var snapshot = (options ?? new LeaseAuditOptions()).Clone();
      snapshot.Validate();

      _options = snapshot;
      _auditRecorder = auditRecorder;

      _channel = Channel.CreateBounded<LeaseAuditWorkItem>(new BoundedChannelOptions(_options.MaxQueuedEvents)
      {
         SingleReader = true,
         SingleWriter = false,
         FullMode = BoundedChannelFullMode.Wait
      });

      _criticalChannel = Channel.CreateBounded<LeaseAuditWorkItem>(new BoundedChannelOptions(_options.MaxQueuedCriticalEvents)
      {
         SingleReader = true,
         SingleWriter = false,
         FullMode = BoundedChannelFullMode.Wait
      });

      _drainTask = Task.Run(DrainLoopAsync);
   }

   /// <summary>Gets the total number of lease events successfully recorded to <see cref="IAuditRecorder"/>.</summary>
   public long TotalRecorded => Volatile.Read(ref _totalRecorded);

   /// <summary>Gets the total number of lease events dropped because the bounded dispatch queue was full.</summary>
   public long TotalDropped => Volatile.Read(ref _totalDropped);

   /// <summary>Gets the total number of lease events that threw while writing to <see cref="IAuditRecorder"/>.</summary>
   public long TotalFailed => Volatile.Read(ref _totalFailed);

   /// <inheritdoc />
   public void OnEvent(in LeaseEvent leaseEvent)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return;
      }

      if (!ShouldAudit(in leaseEvent))
      {
         return;
      }

      var fallbackActor = !string.IsNullOrWhiteSpace(leaseEvent.OwnerId)
         ? leaseEvent.OwnerId
         : _options.DefaultActorId;

      string actorId;
      string scopeId;

      try
      {
         actorId = _options.ActorResolver?.Invoke(leaseEvent) ?? fallbackActor;
         scopeId = _options.ScopeIdResolver?.Invoke(leaseEvent) ?? _options.ScopeId;
      }
      catch
      {
         actorId = fallbackActor;
         scopeId = _options.ScopeId;
      }

      if (string.IsNullOrWhiteSpace(actorId))
      {
         actorId = fallbackActor;
      }

      if (string.IsNullOrWhiteSpace(scopeId))
      {
         scopeId = _options.ScopeId;
      }

      var workItem = new LeaseAuditWorkItem(leaseEvent, actorId, scopeId, FlushBarrier: null);

      if (_channel.Writer.TryWrite(workItem)
          || (IsCriticalEvent(leaseEvent.Kind) && _criticalChannel.Writer.TryWrite(workItem)))
      {
         SignalItemAvailable();
         return;
      }

      if (Volatile.Read(ref _disposed) != 0)
      {
         return;
      }

      Interlocked.Increment(ref _totalDropped);

      try
      {
         _options.OnEventDropped?.Invoke(leaseEvent);
      }
      catch
      {
         // ignored
      }
   }

   /// <summary>
   /// Waits deterministically until all lease events enqueued prior to this call have been dispatched
   /// to <see cref="IAuditRecorder"/>.
   /// </summary>
   public async ValueTask FlushAsync(CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         await _drainTask.WaitAsync(ct).ConfigureAwait(false);
         return;
      }

      var barrier = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var item = new LeaseAuditWorkItem(default, string.Empty, string.Empty, barrier);

      try
      {
         await _channel.Writer.WriteAsync(item, ct).ConfigureAwait(false);
         SignalItemAvailable();
      }
      catch (ChannelClosedException)
      {
         await _drainTask.WaitAsync(ct).ConfigureAwait(false);
         return;
      }

      await barrier.Task.WaitAsync(ct).ConfigureAwait(false);
   }

   /// <inheritdoc />
   public async ValueTask DisposeAsync()
   {
      if (Interlocked.Exchange(ref _disposed, 1) == 0)
      {
         _criticalChannel.Writer.TryComplete();
         _channel.Writer.TryComplete();
         SignalItemAvailable();
      }

      await _drainTask.ConfigureAwait(false);
   }

   /// <inheritdoc />
   public void Dispose()
   {
      if (Interlocked.Exchange(ref _disposed, 1) == 0)
      {
         _criticalChannel.Writer.TryComplete();
         _channel.Writer.TryComplete();
         SignalItemAvailable();
      }

      _drainTask.GetAwaiter().GetResult();
   }

   private void SignalItemAvailable()
   {
      if (Interlocked.Exchange(ref _signalPending, 1) == 0)
      {
         _itemAvailable.Release();
      }
   }

   private static bool IsCriticalEvent(LeaseEventKind kind)
      => kind is LeaseEventKind.ForceRevoked or LeaseEventKind.OwnerRevoked;

   private bool ShouldAudit(in LeaseEvent leaseEvent)
   {
      var enabled = leaseEvent.Kind switch
      {
         LeaseEventKind.Acquired or LeaseEventKind.Reentered => _options.AuditAcquisitions,
         LeaseEventKind.Released => _options.AuditReleases,
         LeaseEventKind.Renewed => _options.AuditRenewals,
         LeaseEventKind.Contended => _options.AuditContentions,
         LeaseEventKind.TimedOut => _options.AuditTimeouts,
         LeaseEventKind.Upgraded or LeaseEventKind.Downgraded => _options.AuditModeTransitions,
         _ => true
      };

      if (!enabled)
      {
         return false;
      }

      if (_options.EventFilter is null)
      {
         return true;
      }

      try
      {
         return _options.EventFilter(leaseEvent);
      }
      catch
      {
         return true;
      }
   }

   private async Task DrainLoopAsync()
   {
      while (true)
      {
         while (_criticalChannel.Reader.TryRead(out var criticalItem))
         {
            await DispatchSingleAsync(criticalItem).ConfigureAwait(false);
         }

         if (_channel.Reader.TryRead(out var item))
         {
            if (item.FlushBarrier is not null)
            {
               while (_criticalChannel.Reader.TryRead(out var criticalBeforeFlush))
               {
                  await DispatchSingleAsync(criticalBeforeFlush).ConfigureAwait(false);
               }

               item.FlushBarrier.TrySetResult();
               continue;
            }

            await DispatchSingleAsync(item).ConfigureAwait(false);
            continue;
         }

         if (Volatile.Read(ref _disposed) != 0)
         {
            if (_criticalChannel.Reader.TryRead(out var finalCritical))
            {
               await DispatchSingleAsync(finalCritical).ConfigureAwait(false);
               continue;
            }

            if (_channel.Reader.TryRead(out var finalItem))
            {
               if (finalItem.FlushBarrier is not null)
               {
                  finalItem.FlushBarrier.TrySetResult();
               }
               else
               {
                  await DispatchSingleAsync(finalItem).ConfigureAwait(false);
               }

               continue;
            }

            return;
         }

         await _itemAvailable.WaitAsync(CancellationToken.None).ConfigureAwait(false);
         Interlocked.Exchange(ref _signalPending, 0);
      }
   }

   private async ValueTask DispatchSingleAsync(LeaseAuditWorkItem item)
   {
      try
      {
         var evt = item.Event;
         var targetId = string.IsNullOrEmpty(evt.Resource.Scope) && string.IsNullOrEmpty(evt.Resource.Key)
            ? "unknown"
            : evt.Resource.ToCanonicalKey();

         var (eventCode, severity, defaultMessage) = ClassifyEvent(in evt, targetId);
         var message = FormatMessage(in evt, defaultMessage);

         await _auditRecorder.RecordRawAsync(
            eventCode: eventCode,
            scopeType: _options.ScopeType,
            scopeId: item.ScopeId,
            actorId: item.ActorId,
            targetId: targetId,
            fields: (ref AuditExtraFieldsWriter fields) => WriteFields(ref fields, in evt, targetId),
            message: message,
            severity: severity,
            category: _options.Category,
            ct: CancellationToken.None).ConfigureAwait(false);

         Interlocked.Increment(ref _totalRecorded);
      }
      catch (Exception ex)
      {
         Interlocked.Increment(ref _totalFailed);

         try
         {
            _options.OnRecorderException?.Invoke(ex);
         }
         catch
         {
            // ignored
         }
      }
   }

   private string FormatMessage(in LeaseEvent evt, string defaultMessage)
   {
      if (_options.MessageFormatter is null)
      {
         return defaultMessage;
      }

      try
      {
         var custom = _options.MessageFormatter(evt);
         return string.IsNullOrWhiteSpace(custom) ? defaultMessage : custom;
      }
      catch
      {
         return defaultMessage;
      }
   }

   private (string EventCode, AuditSeverity Severity, string Message) ClassifyEvent(in LeaseEvent evt, string targetId)
   {
      var modeName = evt.Mode.ToFastString();
      var tokenValue = evt.FencingToken.Value;
      var errorSuffix = evt.ErrorCode.HasValue && evt.ErrorCode.Value != LeaseErrorCode.None
         ? evt.ErrorCode.Value.ToFastString()
         : "None";

      return evt.Kind switch
      {
         LeaseEventKind.Acquired => (
            "lease.acquired",
            _options.LifecycleSeverity,
            string.Create(CultureInfo.InvariantCulture, $"Acquired {modeName} lease on '{targetId}' (fence #{tokenValue}).")),

         LeaseEventKind.Reentered => (
            "lease.reentered",
            _options.LifecycleSeverity,
            string.Create(CultureInfo.InvariantCulture, $"Re-entered {modeName} lease on '{targetId}' (fence #{tokenValue}).")),

         LeaseEventKind.Contended => (
            "lease.contended",
            _options.ContentionSeverity,
            string.Create(CultureInfo.InvariantCulture, $"Contended acquiring {modeName} lease on '{targetId}' ({errorSuffix}).")),

         LeaseEventKind.TimedOut => (
            "lease.timed_out",
            _options.ContentionSeverity,
            string.Create(CultureInfo.InvariantCulture, $"Timed out waiting for {modeName} lease on '{targetId}' after {evt.Duration.TotalMilliseconds:F1}ms.")),

         LeaseEventKind.Renewed => (
            "lease.renewed",
            _options.RenewalSeverity,
            string.Create(CultureInfo.InvariantCulture, $"Renewed {modeName} lease on '{targetId}' (fence #{tokenValue}).")),

         LeaseEventKind.Released => (
            "lease.released",
            _options.LifecycleSeverity,
            string.Create(CultureInfo.InvariantCulture, $"Released {modeName} lease on '{targetId}' (fence #{tokenValue}).")),

         LeaseEventKind.Lost => (
            "lease.lost",
            _options.LossSeverity,
            string.Create(CultureInfo.InvariantCulture, $"Lost {modeName} lease on '{targetId}' (fence #{tokenValue}, {errorSuffix}).")),

         LeaseEventKind.ForceRevoked => (
            "lease.force_revoked",
            _options.RevocationSeverity,
            string.Create(CultureInfo.InvariantCulture, $"Force-revoked lease holder(s) on '{targetId}'.")),

         LeaseEventKind.OwnerRevoked => (
            "lease.owner_revoked",
            _options.RevocationSeverity,
            !string.IsNullOrWhiteSpace(evt.TargetOwnerId)
               ? string.Create(CultureInfo.InvariantCulture, $"Bulk-revoked lease on '{targetId}' during eviction of owner '{evt.TargetOwnerId}'.")
               : string.Create(CultureInfo.InvariantCulture, $"Bulk-revoked lease on '{targetId}' during owner eviction.")),

         LeaseEventKind.LeaderElected => (
            "lease.leader.elected",
            _options.LeadershipSeverity,
            string.Create(CultureInfo.InvariantCulture, $"Elected leader for '{targetId}' (fence #{tokenValue}).")),

         LeaseEventKind.LeaderSteppedDown => (
            "lease.leader.stepped_down",
            _options.LeadershipSeverity,
            string.Create(CultureInfo.InvariantCulture, $"Stepped down from leadership on '{targetId}' (fence #{tokenValue}).")),

         LeaseEventKind.StoreError => (
            "lease.store_error",
            _options.LossSeverity,
            string.Create(CultureInfo.InvariantCulture, $"Lease store error on '{targetId}' ({errorSuffix}).")),

         LeaseEventKind.Upgraded => (
            "lease.upgraded",
            _options.ModeTransitionSeverity,
            string.Create(CultureInfo.InvariantCulture, $"Upgraded lease on '{targetId}' to Exclusive (fence #{tokenValue}).")),

         LeaseEventKind.Downgraded => (
            "lease.downgraded",
            _options.ModeTransitionSeverity,
            string.Create(CultureInfo.InvariantCulture, $"Downgraded lease on '{targetId}' to Read (fence #{tokenValue}).")),

         _ => (
            "lease.event",
            _options.LifecycleSeverity,
            string.Create(CultureInfo.InvariantCulture, $"Lease event '{evt.Kind.ToFastString()}' on '{targetId}' (fence #{tokenValue})."))
      };
   }

   private static void WriteFields(ref AuditExtraFieldsWriter fields, in LeaseEvent evt, string targetId)
   {
      fields.Add("eventKind", evt.Kind.ToFastString());
      fields.Add("resource", targetId);
      fields.Add("resourceKind", evt.Resource.Kind.ToFastString());
      fields.Add("resourceScope", evt.Resource.Scope ?? string.Empty);
      fields.Add("resourceKey", evt.Resource.Key ?? string.Empty);
      fields.Add("mode", evt.Mode.ToFastString());
      fields.Add("ownerId", evt.OwnerId ?? string.Empty);
      fields.Add("fencingToken", evt.FencingToken.Value);
      fields.Add("occurredAtUtc", evt.TimestampUtc);

      if (!string.IsNullOrWhiteSpace(evt.TargetOwnerId))
      {
         fields.Add("targetOwnerId", evt.TargetOwnerId);
      }

      if (evt.Duration > TimeSpan.Zero)
      {
         fields.Add("duration", evt.Duration);
      }

      if (evt.ErrorCode.HasValue && evt.ErrorCode.Value != LeaseErrorCode.None)
      {
         fields.Add("errorCode", evt.ErrorCode.Value.ToFastString());
      }
   }
}
