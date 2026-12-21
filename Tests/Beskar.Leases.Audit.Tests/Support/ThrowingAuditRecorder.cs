using Beskar.Audit.Contracts.Enums;
using Beskar.Audit.Contracts.Interfaces;
using Beskar.Audit.Contracts.Models;
using Beskar.Audit.Contracts.Primitives;

namespace Beskar.Leases.Audit.Tests.Support;

internal sealed class ThrowingAuditRecorder : IAuditRecorder
{
   public ValueTask<AuditRecord> RecordAsync<TEvent>(
      in TEvent auditEvent,
      AuditExtraFieldsAction? extraFields = null,
      AuditSeverity? severityOverride = null,
      CancellationToken ct = default)
      where TEvent : IAuditEvent<TEvent>
      => throw new InvalidOperationException("Recorder failure.");

   public ValueTask<AuditRecord?> RecordDiffAsync<TDiff>(
      string? scopeType,
      string? scopeId,
      string? actorId,
      string? targetId,
      in TDiff before,
      in TDiff after,
      AuditExtraFieldsAction? extraFields = null,
      string? message = null,
      bool recordWhenUnchanged = false,
      string? subjectId = null,
      CancellationToken ct = default)
      where TDiff : IAuditDiffable<TDiff>
      => throw new InvalidOperationException("Recorder failure.");

   public ValueTask<AuditRecord> RecordRawAsync(
      string eventCode,
      string? scopeType = null,
      string? scopeId = null,
      string? actorId = null,
      string? targetId = null,
      AuditExtraFieldsAction? fields = null,
      string? message = null,
      AuditSeverity severity = AuditSeverity.Info,
      string? category = null,
      CancellationToken ct = default)
      => ValueTask.FromException<AuditRecord>(new InvalidOperationException("Simulated recorder failure."));

   public IAuditOperationScope BeginOperation(
      string operationName,
      string? scopeType = null,
      string? scopeId = null,
      string? actorId = null,
      string? targetId = null,
      string? category = null,
      AuditSeverity severity = AuditSeverity.Info)
      => throw new NotSupportedException();
}
