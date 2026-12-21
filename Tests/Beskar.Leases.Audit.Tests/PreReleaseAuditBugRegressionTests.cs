using System.Reflection;
using Beskar.Leases.Audit.Tests.Support;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Audit.Tests;

public sealed class PreReleaseAuditBugRegressionTests
{
   [Test]
   public async Task AuditObserverCoalescesWakeupSignalUnderBurstWithoutUnboundedSemaphoreGrowth()
   {
      var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
      var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

      var recorder = new RecordingAuditRecorder(async () =>
      {
         started.TrySetResult();
         await gate.Task.ConfigureAwait(false);
      });

      await using var observer = new AuditLeaseObserver(recorder, new LeaseAuditOptions { MaxQueuedEvents = 4096 });
      var now = DateTimeOffset.UtcNow;
      var ev = new LeaseEvent(LeaseEventKind.Acquired, LeaseResource.Global("burst-sem"), LeaseMode.Exclusive, "n1", new FencingToken(1UL), now, TimeSpan.Zero);

      observer.OnEvent(in ev);
      await started.Task.WaitAsync(TimeSpan.FromSeconds(2));

      for (var i = 0; i < 500; i++)
      {
         observer.OnEvent(in ev);
      }

      var field = typeof(AuditLeaseObserver).GetField("_itemAvailable", BindingFlags.NonPublic | BindingFlags.Instance)!;
      var semaphore = (SemaphoreSlim)field.GetValue(observer)!;
      var countDuringBurst = semaphore.CurrentCount;

      gate.TrySetResult();
      await observer.FlushAsync();

      await Assert.That(countDuringBurst).IsLessThanOrEqualTo(1);
      await Assert.That(observer.TotalRecorded).IsEqualTo(501L);
   }
}
