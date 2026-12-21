using Beskar.Audit.Contracts.Enums;
using Beskar.Audit.Contracts.Interfaces;
using Beskar.Audit.Contracts.Models;
using Beskar.Audit.Contracts.Primitives;

namespace Beskar.Leases.Benchmarks;

internal sealed class NoOpAuditRecorder : IAuditRecorder
{
   public ValueTask<AuditRecord> RecordAsync<TEvent>(
      in TEvent auditEvent,
      AuditExtraFieldsAction? extraFields = null,
      AuditSeverity? severityOverride = null,
      CancellationToken ct = default)
      where TEvent : IAuditEvent<TEvent>
      => ValueTask.FromResult<AuditRecord>(null!);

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
      => ValueTask.FromResult<AuditRecord?>(null);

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
      => ValueTask.FromResult<AuditRecord>(null!);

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
