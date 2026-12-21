using System.Collections.Concurrent;
using System.Text.Json;
using Beskar.Audit.Contracts.Enums;
using Beskar.Leases.Audit.Tests.Support;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.DependencyInjection;
using Beskar.Leases.Execution;
using Beskar.Leases.Storage;
using Microsoft.Extensions.DependencyInjection;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Audit.Tests;

public sealed class AuditHardeningAndOwnershipTests
{
   [Test]
   public async Task CriticalRevocationEventsSurviveRoutineQueueOverflowAndInvokeDropCallback()
   {
      var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var droppedEvents = new ConcurrentQueue<LeaseEvent>();

      var recorder = new RecordingAuditRecorder(async () =>
      {
         started.TrySetResult();
         await gate.Task.ConfigureAwait(false);
      });

      var options = new LeaseAuditOptions
      {
         MaxQueuedEvents = 1,
         MaxQueuedCriticalEvents = 8,
         OnEventDropped = ev => droppedEvents.Enqueue(ev)
      };

      await using var observer = new AuditLeaseObserver(recorder, options);
      var now = DateTimeOffset.UtcNow;
      var routine = new LeaseEvent(LeaseEventKind.Acquired, LeaseResource.Global("flood"), LeaseMode.Exclusive, "n1", new FencingToken(1UL), now, TimeSpan.Zero);

      observer.OnEvent(in routine);
      await started.Task;

      for (var i = 0; i < 20; i++)
      {
         observer.OnEvent(in routine);
      }

      var forceRevoked = new LeaseEvent(LeaseEventKind.ForceRevoked, LeaseResource.Global("break-glass"), LeaseMode.Exclusive, "admin-1", FencingToken.Zero, now, TimeSpan.Zero);
      var ownerRevoked = new LeaseEvent(LeaseEventKind.OwnerRevoked, LeaseResource.Global("evicted-lock"), LeaseMode.Exclusive, "admin-1", FencingToken.Zero, now, TimeSpan.Zero, null, "dead-pod-9");

      observer.OnEvent(in forceRevoked);
      observer.OnEvent(in ownerRevoked);

      gate.TrySetResult();
      await observer.FlushAsync();

      var droppedList = droppedEvents.ToList();
      await Assert.That(observer.TotalDropped).IsGreaterThan(0L);
      await Assert.That((long)droppedList.Count).IsEqualTo(observer.TotalDropped);
      await Assert.That(droppedList.Any(e => e.Kind is LeaseEventKind.ForceRevoked or LeaseEventKind.OwnerRevoked)).IsFalse();
      await Assert.That(recorder.Calls.Any(c => c.EventCode == "lease.force_revoked" && c.Severity == AuditSeverity.Critical)).IsTrue();
      await Assert.That(recorder.Calls.Any(c => c.EventCode == "lease.owner_revoked" && c.Severity == AuditSeverity.Critical)).IsTrue();
   }

   [Test]
   public async Task OwnerRevokedRecordsEvictedTargetOwnerIdSeparatelyFromActingAdminNode()
   {
      var recorder = new RecordingAuditRecorder();
      await using var store = new InMemoryLeaseStore();
      await using var observer = new AuditLeaseObserver(recorder);
      await using var adminManager = LeaseManager.CreateBuilder()
         .WithOwnerId("admin-console")
         .UseStore(store, ownsStore: false)
         .UseBeskarAudit(observer)
         .WithAutoRenew(false)
         .Build();

      var res = LeaseResource.Entity("job", "evict-target-1");
      var acquired = await store.TryAcquireAsync(new LeaseAcquireRequest(res, LeaseMode.Exclusive, "evicted-pod-7", "l1", TimeSpan.FromMinutes(5)));
      await Assert.That(acquired.IsSuccess).IsTrue();

      var revoked = await adminManager.RevokeByOwnerAsync("evicted-pod-7");
      await Assert.That(revoked.Success).IsEqualTo(1);

      await observer.FlushAsync();

      var call = recorder.Calls.Single(c => c.EventCode == "lease.owner_revoked");
      await Assert.That(call.ActorId).IsEqualTo("admin-console");
      await Assert.That(call.Message).Contains("evicted-pod-7");

      using var doc = JsonDocument.Parse(call.FieldsJson);
      var root = doc.RootElement;
      await Assert.That(root.GetProperty("ownerId").GetString()).IsEqualTo("admin-console");
      await Assert.That(root.GetProperty("targetOwnerId").GetString()).IsEqualTo("evicted-pod-7");
   }

   [Test]
   public async Task OptionsMutationAfterConstructionDoesNotAlterObserverBehavior()
   {
      var recorder = new RecordingAuditRecorder();
      var options = new LeaseAuditOptions
      {
         Category = "SecurityLeases",
         ScopeId = "cluster-a",
         AuditAcquisitions = true
      };

      await using var observer = new AuditLeaseObserver(recorder, options);

      options.Category = "";
      options.ScopeId = "";
      options.AuditAcquisitions = false;
      options.MaxQueuedCriticalEvents = -1;

      var ev = new LeaseEvent(LeaseEventKind.Acquired, LeaseResource.Global("snap"), LeaseMode.Exclusive, "n1", new FencingToken(1UL), DateTimeOffset.UtcNow, TimeSpan.Zero);
      observer.OnEvent(in ev);
      await observer.FlushAsync();

      await Assert.That(recorder.Calls.Count).IsEqualTo(1);
      await Assert.That(recorder.Calls[0].Category).IsEqualTo("SecurityLeases");
      await Assert.That(recorder.Calls[0].ScopeId).IsEqualTo("cluster-a");
   }

   [Test]
   public async Task StandaloneUseBeskarAuditWithRecorderDrainsAndDisposesWhenManagerDisposes()
   {
      var recorder = new RecordingAuditRecorder(async () => await Task.Yield());
      var manager = LeaseManager.CreateBuilder()
         .WithOwnerId("standalone-owned")
         .UseBeskarAudit(recorder)
         .WithAutoRenew(false)
         .Build();

      await using (var _ = (await manager.AcquireGlobalAsync("drain-on-dispose")).Success!)
      {
      }

      await manager.DisposeAsync();

      await Assert.That(recorder.Calls.Count).IsEqualTo(2);
   }

   [Test]
   public async Task CallerManagedAuditObserverRemainsAliveAfterDiContainerDisposes()
   {
      var recorder = new RecordingAuditRecorder();
      await using var externalObserver = new AuditLeaseObserver(recorder);

      var services = new ServiceCollection();
      services.AddBeskarLeases(b => b
         .WithOwnerId("di-non-owning")
         .UseInMemoryStore()
         .UseBeskarAudit(externalObserver)
         .WithAutoRenew(false));

      await using (var provider = services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true, ValidateOnBuild = true }))
      {
         var manager = provider.GetRequiredService<ILeaseManager>();
         await using var lease = (await manager.AcquireGlobalAsync("di-shared")).Success!;
      }

      var postDisposeEv = new LeaseEvent(LeaseEventKind.Acquired, LeaseResource.Global("after-di"), LeaseMode.Exclusive, "caller", new FencingToken(9UL), DateTimeOffset.UtcNow, TimeSpan.Zero);
      externalObserver.OnEvent(in postDisposeEv);
      await externalObserver.FlushAsync();

      await Assert.That(recorder.Calls.Any(c => c.TargetId == "Global:global:after-di")).IsTrue();
   }

   [Test]
   public async Task SyncDisposeCompletesWithoutPostingToCallerSynchronizationContext()
   {
      var recorder = new RecordingAuditRecorder(async () => await Task.Delay(10));
      var observer = new AuditLeaseObserver(recorder);
      var ev = new LeaseEvent(LeaseEventKind.Acquired, LeaseResource.Global("sync-dispose"), LeaseMode.Exclusive, "n1", new FencingToken(1UL), DateTimeOffset.UtcNow, TimeSpan.Zero);
      observer.OnEvent(in ev);

      var previous = SynchronizationContext.Current;
      SynchronizationContext.SetSynchronizationContext(new RejectingSyncContext());

      try
      {
         observer.Dispose();
      }
      finally
      {
         SynchronizationContext.SetSynchronizationContext(previous);
      }

      await Assert.That(observer.TotalRecorded).IsEqualTo(1L);
   }
}
