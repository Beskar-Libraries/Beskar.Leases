using System.Text.Json;
using Beskar.Audit.Contracts.Enums;
using Beskar.Audit.Contracts.Models;
using Beskar.Audit.DependencyInjection;
using Beskar.Audit.Integrity;
using Beskar.Audit.Sinks.DependencyInjection;
using Beskar.Audit.Sinks.Memory;
using Beskar.Leases.Audit.Tests.Support;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.DependencyInjection;
using Beskar.Leases.Execution;
using Microsoft.Extensions.DependencyInjection;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Audit.Tests;

public sealed class AuditLeaseObserverTests
{
   [Test]
   [Arguments(LeaseEventKind.Acquired, "lease.acquired", AuditSeverity.Info)]
   [Arguments(LeaseEventKind.Reentered, "lease.reentered", AuditSeverity.Info)]
   [Arguments(LeaseEventKind.Contended, "lease.contended", AuditSeverity.Warning)]
   [Arguments(LeaseEventKind.TimedOut, "lease.timed_out", AuditSeverity.Warning)]
   [Arguments(LeaseEventKind.Renewed, "lease.renewed", AuditSeverity.Trace)]
   [Arguments(LeaseEventKind.Released, "lease.released", AuditSeverity.Info)]
   [Arguments(LeaseEventKind.Lost, "lease.lost", AuditSeverity.Warning)]
   [Arguments(LeaseEventKind.ForceRevoked, "lease.force_revoked", AuditSeverity.Critical)]
   [Arguments(LeaseEventKind.OwnerRevoked, "lease.owner_revoked", AuditSeverity.Critical)]
   [Arguments(LeaseEventKind.LeaderElected, "lease.leader.elected", AuditSeverity.Notice)]
   [Arguments(LeaseEventKind.LeaderSteppedDown, "lease.leader.stepped_down", AuditSeverity.Notice)]
   [Arguments(LeaseEventKind.StoreError, "lease.store_error", AuditSeverity.Warning)]
   [Arguments(LeaseEventKind.Upgraded, "lease.upgraded", AuditSeverity.Notice)]
   [Arguments(LeaseEventKind.Downgraded, "lease.downgraded", AuditSeverity.Notice)]
   [Arguments((LeaseEventKind)99, "lease.event", AuditSeverity.Info)]
   public async Task EveryLeaseEventKindMapsToExpectedEventCodeSeverityAndStructuredFields(
      LeaseEventKind kind,
      string expectedCode,
      AuditSeverity expectedSeverity)
   {
      var recorder = new RecordingAuditRecorder();
      var options = new LeaseAuditOptions
      {
         AuditRenewals = true,
         AuditContentions = true
      };

      await using var observer = new AuditLeaseObserver(recorder, options);
      var res = LeaseResource.Entity("order", "ord-42");
      var evt = new LeaseEvent(
         kind,
         res,
         LeaseMode.Exclusive,
         "node-7",
         new FencingToken(19UL),
         new DateTimeOffset(2026, 6, 15, 12, 0, 0, TimeSpan.Zero),
         TimeSpan.FromMilliseconds(45),
         LeaseErrorCode.AlreadyHeld);

      observer.OnEvent(in evt);
      await observer.FlushAsync();

      await Assert.That(observer.TotalRecorded).IsEqualTo(1L);
      await Assert.That(observer.TotalDropped).IsEqualTo(0L);
      await Assert.That(observer.TotalFailed).IsEqualTo(0L);
      await Assert.That(recorder.Calls.Count).IsEqualTo(1);

      var call = recorder.Calls[0];
      await Assert.That(call.EventCode).IsEqualTo(expectedCode);
      await Assert.That(call.Severity).IsEqualTo(expectedSeverity);
      await Assert.That(call.ActorId).IsEqualTo("node-7");
      await Assert.That(call.ScopeType).IsEqualTo("leases");
      await Assert.That(call.ScopeId).IsEqualTo("default");
      await Assert.That(call.TargetId).IsEqualTo("Entity:order:ord-42");
      await Assert.That(call.Category).IsEqualTo("Leases");

      using var doc = JsonDocument.Parse(call.FieldsJson);
      var root = doc.RootElement;
      await Assert.That(root.GetProperty("resource").GetString()).IsEqualTo("Entity:order:ord-42");
      await Assert.That(root.GetProperty("resourceKind").GetString()).IsEqualTo("Entity");
      await Assert.That(root.GetProperty("resourceScope").GetString()).IsEqualTo("order");
      await Assert.That(root.GetProperty("resourceKey").GetString()).IsEqualTo("ord-42");
      await Assert.That(root.GetProperty("mode").GetString()).IsEqualTo("Exclusive");
      await Assert.That(root.GetProperty("ownerId").GetString()).IsEqualTo("node-7");
      await Assert.That(root.GetProperty("fencingToken").GetUInt64()).IsEqualTo(19UL);
      await Assert.That(root.GetProperty("errorCode").GetString()).IsEqualTo("AlreadyHeld");
      await Assert.That(root.TryGetProperty("duration", out _)).IsTrue();
   }

   [Test]
   [MatrixDataSource]
   public async Task CategoryTogglesFilterOptionalEventsWhileCriticalEventsAlwaysAudit(
      [Matrix(true, false)] bool auditAcquisitions,
      [Matrix(true, false)] bool auditReleases,
      [Matrix(true, false)] bool auditRenewals,
      [Matrix(true, false)] bool auditContentions,
      [Matrix(true, false)] bool auditTimeouts,
      [Matrix(true, false)] bool auditTransitions)
   {
      var recorder = new RecordingAuditRecorder();
      var options = new LeaseAuditOptions
      {
         AuditAcquisitions = auditAcquisitions,
         AuditReleases = auditReleases,
         AuditRenewals = auditRenewals,
         AuditContentions = auditContentions,
         AuditTimeouts = auditTimeouts,
         AuditModeTransitions = auditTransitions
      };

      await using var observer = new AuditLeaseObserver(recorder, options);
      var res = LeaseResource.Global("toggle");
      var now = DateTimeOffset.UtcNow;

      LeaseEventKind[] allKinds =
      [
         LeaseEventKind.Acquired,
         LeaseEventKind.Reentered,
         LeaseEventKind.Released,
         LeaseEventKind.Renewed,
         LeaseEventKind.Contended,
         LeaseEventKind.TimedOut,
         LeaseEventKind.Upgraded,
         LeaseEventKind.Downgraded,
         LeaseEventKind.ForceRevoked,
         LeaseEventKind.OwnerRevoked,
         LeaseEventKind.Lost,
         LeaseEventKind.LeaderElected,
         LeaseEventKind.LeaderSteppedDown,
         LeaseEventKind.StoreError
      ];

      for (var i = 0; i < allKinds.Length; i++)
      {
         var ev = new LeaseEvent(allKinds[i], res, LeaseMode.Exclusive, "n1", new FencingToken(1UL), now, TimeSpan.Zero);
         observer.OnEvent(in ev);
      }

      await observer.FlushAsync();

      var expectedCount = 6
         + (auditAcquisitions ? 2 : 0)
         + (auditReleases ? 1 : 0)
         + (auditRenewals ? 1 : 0)
         + (auditContentions ? 1 : 0)
         + (auditTimeouts ? 1 : 0)
         + (auditTransitions ? 2 : 0);

      await Assert.That(recorder.Calls.Count).IsEqualTo(expectedCount);
   }

   [Test]
   public async Task CustomResolversFormatterAndFailClosedFilterHandleNormalAndThrowingDelegates()
   {
      var recorder = new RecordingAuditRecorder();
      var options = new LeaseAuditOptions
      {
         DefaultActorId = "fallback-actor",
         ScopeId = "fallback-scope",
         ActorResolver = e => e.Resource.Key == "throw" ? throw new InvalidOperationException("actor boom") : "custom-actor",
         ScopeIdResolver = e => e.Resource.Key == "throw" ? throw new InvalidOperationException("scope boom") : "custom-scope",
         MessageFormatter = e => e.Resource.Key == "throw" ? throw new InvalidOperationException("fmt boom") : $"CUSTOM:{e.Resource.Key}",
         EventFilter = e => e.Resource.Key switch
         {
            "drop" => false,
            "throw" => throw new InvalidOperationException("filter boom"),
            _ => true
         }
      };

      await using var observer = new AuditLeaseObserver(recorder, options);
      var now = DateTimeOffset.UtcNow;

      var dropped = new LeaseEvent(LeaseEventKind.Acquired, LeaseResource.Global("drop"), LeaseMode.Exclusive, "n1", new FencingToken(1UL), now, TimeSpan.Zero);
      var custom = new LeaseEvent(LeaseEventKind.Acquired, LeaseResource.Global("ok"), LeaseMode.Exclusive, "n1", new FencingToken(2UL), now, TimeSpan.Zero);
      var throwing = new LeaseEvent(LeaseEventKind.Acquired, LeaseResource.Global("throw"), LeaseMode.Exclusive, "", new FencingToken(3UL), now, TimeSpan.Zero);
      var emptyResource = new LeaseEvent(LeaseEventKind.ForceRevoked, default, LeaseMode.Exclusive, "   ", new FencingToken(4UL), now, TimeSpan.Zero);

      observer.OnEvent(in dropped);
      observer.OnEvent(in custom);
      observer.OnEvent(in throwing);
      observer.OnEvent(in emptyResource);
      await observer.FlushAsync();

      await Assert.That(recorder.Calls.Count).IsEqualTo(3);
      await Assert.That(recorder.Calls[0].ActorId).IsEqualTo("custom-actor");
      await Assert.That(recorder.Calls[0].ScopeId).IsEqualTo("custom-scope");
      await Assert.That(recorder.Calls[0].Message).IsEqualTo("CUSTOM:ok");
      await Assert.That(recorder.Calls[1].ActorId).IsEqualTo("fallback-actor");
      await Assert.That(recorder.Calls[1].ScopeId).IsEqualTo("fallback-scope");
      await Assert.That(recorder.Calls[1].Message).Contains("Acquired Exclusive lease");
      await Assert.That(recorder.Calls[2].TargetId).IsEqualTo("unknown");
   }

   [Test]
   public async Task RecorderFailureIncrementsTotalFailedAndIsolatesThrowingExceptionCallback()
   {
      var callbackCalls = 0;
      var options = new LeaseAuditOptions
      {
         OnRecorderException = _ =>
         {
            Interlocked.Increment(ref callbackCalls);
            throw new InvalidOperationException("callback boom");
         }
      };

      await using var observer = new AuditLeaseObserver(new ThrowingAuditRecorder(), options);
      var ev = new LeaseEvent(LeaseEventKind.Acquired, LeaseResource.Global("fail"), LeaseMode.Exclusive, "n1", new FencingToken(1UL), DateTimeOffset.UtcNow, TimeSpan.Zero);

      observer.OnEvent(in ev);
      observer.OnEvent(in ev);
      await observer.FlushAsync();

      await Assert.That(observer.TotalRecorded).IsEqualTo(0L);
      await Assert.That(observer.TotalFailed).IsEqualTo(2L);
      await Assert.That(callbackCalls).IsEqualTo(2);
   }

   [Test]
   public async Task BoundedChannelOverflowDropsExcessWithoutBlockingCaller()
   {
      var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var recorder = new RecordingAuditRecorder(async () =>
      {
         started.TrySetResult();
         await gate.Task.ConfigureAwait(false);
      });

      await using var observer = new AuditLeaseObserver(recorder, new LeaseAuditOptions { MaxQueuedEvents = 1 });
      var ev = new LeaseEvent(LeaseEventKind.Acquired, LeaseResource.Global("burst"), LeaseMode.Exclusive, "n1", new FencingToken(1UL), DateTimeOffset.UtcNow, TimeSpan.Zero);

      observer.OnEvent(in ev);
      await started.Task;

      for (var i = 0; i < 20; i++)
      {
         observer.OnEvent(in ev);
      }

      gate.TrySetResult();
      await observer.FlushAsync();

      await Assert.That(observer.TotalDropped).IsGreaterThan(0L);
      await Assert.That(observer.TotalRecorded + observer.TotalDropped).IsEqualTo(21L);
   }

   [Test]
   public async Task DisposeAndDisposeAsyncAreIdempotentAndIgnoreSubsequentEvents()
   {
      var recorder = new RecordingAuditRecorder();
      var observer = new AuditLeaseObserver(recorder);
      var ev = new LeaseEvent(LeaseEventKind.Acquired, LeaseResource.Global("disp"), LeaseMode.Exclusive, "n1", new FencingToken(1UL), DateTimeOffset.UtcNow, TimeSpan.Zero);

      observer.OnEvent(in ev);
      await observer.DisposeAsync();
      await observer.DisposeAsync();
      observer.Dispose();
      observer.OnEvent(in ev);
      await observer.FlushAsync();

      await Assert.That(observer.TotalRecorded).IsEqualTo(1L);
   }

   [Test]
   [Arguments("", "leases", "default", "system", 10)]
   [Arguments("Leases", "", "default", "system", 10)]
   [Arguments("Leases", "leases", "   ", "system", 10)]
   [Arguments("Leases", "leases", "default", "", 10)]
   [Arguments("Leases", "leases", "default", "system", 0)]
   [Arguments("Leases", "leases", "default", "system", -5)]
   public async Task InvalidOptionsAreRejectedOnConstruction(
      string category,
      string scopeType,
      string scopeId,
      string defaultActor,
      int maxQueued)
   {
      var options = new LeaseAuditOptions
      {
         Category = category,
         ScopeType = scopeType,
         ScopeId = scopeId,
         DefaultActorId = defaultActor,
         MaxQueuedEvents = maxQueued
      };

      await Assert.That(() => new AuditLeaseObserver(new RecordingAuditRecorder(), options)).Throws<ArgumentException>();
   }

   [Test]
   public async Task StandaloneUseBeskarAuditWithoutRecorderThrowsClearInvalidOperationException()
   {
      await Assert.That(() => LeaseManager.CreateBuilder().UseBeskarAudit().Build()).Throws<InvalidOperationException>();
   }

   [Test]
   public async Task FullBeskarAuditIntegrationProducesValidSha256HashChainUnderStrictDiValidation()
   {
      var services = new ServiceCollection();
      services.AddBeskarAudit(o => o.HashChainMode = AuditHashChainMode.InRecorder).AddInMemorySink();
      services.AddBeskarLeasesAudit(o =>
      {
         o.ScopeId = "audit-test-cluster";
         o.AuditRenewals = true;
         o.AuditContentions = true;
      });
      services.AddBeskarLeasesAudit(o =>
      {
         o.ScopeId = "audit-test-cluster";
         o.AuditRenewals = true;
         o.AuditContentions = true;
      });
      services.AddBeskarLeases(b => b.WithOwnerId("audited-node").UseInMemoryStore().WithAutoRenew(false));

      await using var provider = services.BuildServiceProvider(new ServiceProviderOptions
      {
         ValidateScopes = true,
         ValidateOnBuild = true
      });

      var manager = provider.GetRequiredService<ILeaseManager>();
      var observer = provider.GetRequiredService<AuditLeaseObserver>();
      var sink = provider.GetRequiredService<InMemoryAuditSink>();

      var res = LeaseResource.Entity("order", "audit-1");
      await using (var l = (await manager.AcquireAsync(res)).Success!)
      {
         _ = await manager.TryAcquireAsync(res);
         _ = await l.RenewAsync();
      }

      var rw = LeaseResource.Table("public", "ledger");
      await using (var r = (await manager.AcquireAsync(rw, LeaseMode.Read)).Success!)
      {
         _ = await r.UpgradeToWriteAsync();
         _ = await r.DowngradeToReadAsync();
      }

      _ = (await manager.AcquireAsync(LeaseResource.Global("revoke-me"))).Success!;
      await manager.ForceRevokeAsync(LeaseResource.Global("revoke-me"));

      await observer.FlushAsync();

      var records = sink.Snapshot().OrderBy(static r => r.ScopeSequence.Value).ToList();
      var verification = await AuditChainVerifier.VerifyAsync(ToAsyncEnumerable(records));

      await Assert.That(records.Count).IsEqualTo(10);
      await Assert.That(verification.IsValid).IsTrue();
      await Assert.That(verification.VerifiedCount).IsEqualTo(10);
      await Assert.That(observer.TotalDropped).IsEqualTo(0L);
      await Assert.That(observer.TotalFailed).IsEqualTo(0L);
   }

   [Test]
   public async Task BuilderUseBeskarAuditOverloadsWireStandaloneAndDiCleanly()
   {
      var recorder1 = new RecordingAuditRecorder();
      await using var standaloneDirect = LeaseManager.CreateBuilder()
         .WithOwnerId("standalone-1")
         .UseBeskarAudit(recorder1)
         .WithAutoRenew(false)
         .Build();

      await using (var _ = (await standaloneDirect.AcquireGlobalAsync("s1")).Success!)
      {
      }

      var recorder2 = new RecordingAuditRecorder();
      await using var managedObserver = new AuditLeaseObserver(recorder2);
      await using var standaloneManaged = LeaseManager.CreateBuilder()
         .WithOwnerId("standalone-2")
         .UseBeskarAudit(managedObserver)
         .WithAutoRenew(false)
         .Build();

      await using (var _ = (await standaloneManaged.AcquireGlobalAsync("s2")).Success!)
      {
      }

      await managedObserver.FlushAsync();
      await Assert.That(recorder2.Calls.Count).IsEqualTo(2);

      var services = new ServiceCollection();
      services.AddBeskarAudit(o => o.HashChainMode = AuditHashChainMode.InRecorder).AddInMemorySink();
      services.AddBeskarLeases(b => b.WithOwnerId("di-builder").UseInMemoryStore().UseBeskarAudit(o => o.ScopeId = "di-scope").WithAutoRenew(false));

      await using var provider = services.BuildServiceProvider(new ServiceProviderOptions
      {
         ValidateScopes = true,
         ValidateOnBuild = true
      });

      var mgr = provider.GetRequiredService<ILeaseManager>();
      await using (var _ = (await mgr.AcquireGlobalAsync("s3")).Success!)
      {
      }

      var sink = provider.GetRequiredService<InMemoryAuditSink>();
      var observers = provider.GetServices<ILeaseObserver>().OfType<AuditLeaseObserver>().ToList();
      await Assert.That(observers.Count).IsEqualTo(1);
      await observers[0].FlushAsync();
      await Assert.That(sink.Snapshot().Count).IsEqualTo(2);
   }

   private static async IAsyncEnumerable<AuditRecord> ToAsyncEnumerable(IReadOnlyList<AuditRecord> items)
   {
      for (var i = 0; i < items.Count; i++)
      {
         yield return items[i];
      }

      await Task.CompletedTask;
   }
}
