using Beskar.Audit.Contracts.Enums;
using Beskar.Leases.Contracts.Models;

namespace Beskar.Leases.Audit;

/// <summary>
/// Configuration options controlling how <c>Beskar.Leases</c> lifecycle, revocation, failover,
/// and mode-transition events are recorded into <c>Beskar.Audit</c>.
/// </summary>
public sealed class LeaseAuditOptions
{
   /// <summary>Gets or sets the audit event category. Defaults to <c>"Leases"</c>.</summary>
   public string Category { get; set; } = "Leases";

   /// <summary>Gets or sets the audit scope type. Defaults to <c>"leases"</c>.</summary>
   public string ScopeType { get; set; } = "leases";

   /// <summary>Gets or sets the default audit scope identifier when <see cref="ScopeIdResolver"/> is unset or returns empty. Defaults to <c>"default"</c>.</summary>
   public string ScopeId { get; set; } = "default";

   /// <summary>Gets or sets the fallback actor identifier when <see cref="ActorResolver"/> is unset and the event has no owner identifier. Defaults to <c>"system"</c>.</summary>
   public string DefaultActorId { get; set; } = "system";

   /// <summary>Gets or sets the maximum number of buffered routine audit events awaiting asynchronous dispatch. Defaults to 8192.</summary>
   public int MaxQueuedEvents { get; set; } = 8_192;

   /// <summary>
   /// Gets or sets the reserved queue capacity for critical revocation events (<c>ForceRevoked</c>, <c>OwnerRevoked</c>)
   /// so bursts of routine lifecycle events cannot drop break-glass audit records. Defaults to 256.
   /// </summary>
   public int MaxQueuedCriticalEvents { get; set; } = 256;

   /// <summary>Gets or sets whether routine lease acquisition and re-entry events are recorded. Defaults to <see langword="true"/>.</summary>
   public bool AuditAcquisitions { get; set; } = true;

   /// <summary>Gets or sets whether clean lease release events are recorded. Defaults to <see langword="true"/>.</summary>
   public bool AuditReleases { get; set; } = true;

   /// <summary>Gets or sets whether manual and background heartbeat renewal events are recorded. Defaults to <see langword="false"/>.</summary>
   public bool AuditRenewals { get; set; }

   /// <summary>Gets or sets whether immediate acquisition contention events are recorded. Defaults to <see langword="false"/>.</summary>
   public bool AuditContentions { get; set; }

   /// <summary>Gets or sets whether acquisition wait timeout events are recorded. Defaults to <see langword="true"/>.</summary>
   public bool AuditTimeouts { get; set; } = true;

   /// <summary>Gets or sets whether reader-to-writer upgrade and writer-to-reader downgrade transitions are recorded. Defaults to <see langword="true"/>.</summary>
   public bool AuditModeTransitions { get; set; } = true;

   /// <summary>Gets or sets the severity recorded for routine lease acquisitions, releases, and re-entries. Defaults to <see cref="AuditSeverity.Info"/>.</summary>
   public AuditSeverity LifecycleSeverity { get; set; } = AuditSeverity.Info;

   /// <summary>Gets or sets the severity recorded for lease renewal events when <see cref="AuditRenewals"/> is enabled. Defaults to <see cref="AuditSeverity.Trace"/>.</summary>
   public AuditSeverity RenewalSeverity { get; set; } = AuditSeverity.Trace;

   /// <summary>Gets or sets the severity recorded for lease contentions and acquisition timeouts. Defaults to <see cref="AuditSeverity.Warning"/>.</summary>
   public AuditSeverity ContentionSeverity { get; set; } = AuditSeverity.Warning;

   /// <summary>Gets or sets the severity recorded for lock mode upgrades and downgrades. Defaults to <see cref="AuditSeverity.Notice"/>.</summary>
   public AuditSeverity ModeTransitionSeverity { get; set; } = AuditSeverity.Notice;

   /// <summary>Gets or sets the severity recorded for leader election acquisitions and step-downs. Defaults to <see cref="AuditSeverity.Notice"/>.</summary>
   public AuditSeverity LeadershipSeverity { get; set; } = AuditSeverity.Notice;

   /// <summary>Gets or sets the severity recorded for unexpected lease losses and backing store errors. Defaults to <see cref="AuditSeverity.Warning"/>.</summary>
   public AuditSeverity LossSeverity { get; set; } = AuditSeverity.Warning;

   /// <summary>Gets or sets the severity recorded for administrative force revocations and bulk owner evictions. Defaults to <see cref="AuditSeverity.Critical"/>.</summary>
   public AuditSeverity RevocationSeverity { get; set; } = AuditSeverity.Critical;

   /// <summary>
   /// Gets or sets an optional predicate evaluated synchronously after built-in category toggles
   /// to include or exclude specific <see cref="LeaseEvent"/> entries.
   /// </summary>
   public Func<LeaseEvent, bool>? EventFilter { get; set; }

   /// <summary>
   /// Gets or sets an optional delegate evaluated synchronously on the calling thread to capture
   /// the active actor identifier before asynchronous audit dispatch.
   /// </summary>
   public Func<LeaseEvent, string?>? ActorResolver { get; set; }

   /// <summary>
   /// Gets or sets an optional delegate evaluated synchronously on the calling thread to capture
   /// the audit scope identifier (for example, tenant or cluster partition) before asynchronous dispatch.
   /// </summary>
   public Func<LeaseEvent, string?>? ScopeIdResolver { get; set; }

   /// <summary>
   /// Gets or sets an optional delegate producing a custom human-readable audit message for a <see cref="LeaseEvent"/>.
   /// When <see langword="null"/> or returning empty, the built-in message is used.
   /// </summary>
   public Func<LeaseEvent, string?>? MessageFormatter { get; set; }

   /// <summary>Gets or sets an optional callback notified if the underlying <c>IAuditRecorder</c> throws during background dispatch.</summary>
   public Action<Exception>? OnRecorderException { get; set; }

   /// <summary>Gets or sets an optional callback notified synchronously if an audit event is dropped because its bounded queue is full.</summary>
   public Action<LeaseEvent>? OnEventDropped { get; set; }

   internal void Validate()
   {
      ArgumentException.ThrowIfNullOrWhiteSpace(Category);
      ArgumentException.ThrowIfNullOrWhiteSpace(ScopeType);
      ArgumentException.ThrowIfNullOrWhiteSpace(ScopeId);
      ArgumentException.ThrowIfNullOrWhiteSpace(DefaultActorId);
      ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxQueuedEvents);
      ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxQueuedCriticalEvents);
   }

   internal LeaseAuditOptions Clone()
      => new()
      {
         Category = Category,
         ScopeType = ScopeType,
         ScopeId = ScopeId,
         DefaultActorId = DefaultActorId,
         MaxQueuedEvents = MaxQueuedEvents,
         MaxQueuedCriticalEvents = MaxQueuedCriticalEvents,
         AuditAcquisitions = AuditAcquisitions,
         AuditReleases = AuditReleases,
         AuditRenewals = AuditRenewals,
         AuditContentions = AuditContentions,
         AuditTimeouts = AuditTimeouts,
         AuditModeTransitions = AuditModeTransitions,
         LifecycleSeverity = LifecycleSeverity,
         RenewalSeverity = RenewalSeverity,
         ContentionSeverity = ContentionSeverity,
         ModeTransitionSeverity = ModeTransitionSeverity,
         LeadershipSeverity = LeadershipSeverity,
         LossSeverity = LossSeverity,
         RevocationSeverity = RevocationSeverity,
         EventFilter = EventFilter,
         ActorResolver = ActorResolver,
         ScopeIdResolver = ScopeIdResolver,
         MessageFormatter = MessageFormatter,
         OnRecorderException = OnRecorderException,
         OnEventDropped = OnEventDropped
      };
}
