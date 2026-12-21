using Beskar.Audit.Contracts.Enums;

namespace Beskar.Leases.Audit.Tests.Support;

internal sealed record CapturedAuditCall(
   string EventCode,
   string? ScopeType,
   string? ScopeId,
   string? ActorId,
   string? TargetId,
   string? Message,
   AuditSeverity Severity,
   string? Category,
   string FieldsJson);
