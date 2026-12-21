using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using Beskar.Audit.Contracts.Enums;
using Beskar.Audit.Contracts.Interfaces;
using Beskar.Audit.Contracts.Models;
using Beskar.Audit.Contracts.Primitives;

namespace Beskar.Leases.Audit.Tests.Support;

internal sealed class RecordingAuditRecorder : IAuditRecorder
{
   private readonly ConcurrentQueue<CapturedAuditCall> _calls = new();
   private readonly Func<ValueTask>? _delayHook;

   public RecordingAuditRecorder(Func<ValueTask>? delayHook = null)
   {
      _delayHook = delayHook;
   }

   public IReadOnlyList<CapturedAuditCall> Calls => _calls.ToArray();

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

   public async ValueTask<AuditRecord> RecordRawAsync(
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
   {
      if (_delayHook is not null)
      {
         await _delayHook().ConfigureAwait(false);
      }

      var json = "{}";

      if (fields is not null)
      {
         using var stream = new MemoryStream();
         using (var writer = new Utf8JsonWriter(stream))
         {
            writer.WriteStartObject();
            var extraWriter = new AuditExtraFieldsWriter(writer);
            fields(ref extraWriter);
            writer.WriteEndObject();
         }

         json = Encoding.UTF8.GetString(stream.ToArray());
      }

      _calls.Enqueue(new CapturedAuditCall(eventCode, scopeType, scopeId, actorId, targetId, message, severity, category, json));
      return null!;
   }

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
