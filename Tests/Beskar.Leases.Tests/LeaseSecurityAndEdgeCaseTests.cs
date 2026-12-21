using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.Execution;
using Beskar.Leases.Storage;
using Beskar.Leases.Tests.Support;
using Beskar.Memory.Writers;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Tests;

public sealed class LeaseSecurityAndEdgeCaseTests
{
   [Test]
   [MatrixDataSource]
   public async Task ReentryMatrixEnforcesExactModeCompatibility(
      [Matrix(LeaseMode.Exclusive, LeaseMode.Read, LeaseMode.Semaphore)] LeaseMode outerMode,
      [Matrix(LeaseMode.Exclusive, LeaseMode.Read, LeaseMode.Semaphore)] LeaseMode innerMode,
      [Matrix(false, true)] bool allowReentry)
   {
      await using var mgr = LeaseManager.CreateBuilder().WithOwnerId("reentry-mat").WithAutoRenew(false).Build();
      var res = LeaseResource.Global($"re-{outerMode.ToFastString()}-{innerMode.ToFastString()}-{allowReentry}");
      var outerOpts = new LeaseAcquireOptions(AllowReentry: allowReentry);
      var innerOpts = new LeaseAcquireOptions(AllowReentry: allowReentry);

      await using var outer = (await mgr.TryAcquireAsync(res, outerMode, 1, outerOpts)).Success!;
      var innerResult = await mgr.TryAcquireAsync(res, innerMode, 1, innerOpts);

      var expectedReenter = allowReentry && ((outerMode == LeaseMode.Exclusive && innerMode is LeaseMode.Exclusive or LeaseMode.Read) || (outerMode == LeaseMode.Read && innerMode == LeaseMode.Read));
      var expectedDirectCoexist = outerMode == LeaseMode.Read && innerMode == LeaseMode.Read;
      var expectedSuccess = expectedReenter || expectedDirectCoexist;

      await Assert.That(innerResult.IsSuccess).IsEqualTo(expectedSuccess);

      if (innerResult.IsSuccess)
      {
         if (expectedReenter)
         {
            await Assert.That(innerResult.Success!.FencingToken).IsEqualTo(outer.FencingToken);
         }

         await innerResult.Success!.DisposeAsync();
      }
      else
      {
         await Assert.That(innerResult.Error.Code).IsEqualTo(LeaseErrorCode.AlreadyHeld);
      }
   }

   [Test]
   [MatrixDataSource]
   public async Task HandleOperationsAfterReleaseOrRevocationFailClosedWithLeaseLost(
      [Matrix(LeaseMode.Exclusive, LeaseMode.Read)] LeaseMode initialMode,
      [Matrix(false, true)] bool forceRevokeInsteadOfRelease)
   {
      await using var store = new InMemoryLeaseStore();
      await using var mgr = LeaseManager.CreateBuilder().WithOwnerId("post-loss").UseStore(store).WithAutoRenew(false).Build();
      var res = LeaseResource.Global($"pl-{initialMode.ToFastString()}-{forceRevokeInsteadOfRelease}");

      var handle = (await mgr.AcquireAsync(res, initialMode)).Success!;

      if (forceRevokeInsteadOfRelease)
      {
         await mgr.ForceRevokeAsync(res);
      }
      else
      {
         await handle.ReleaseAsync();
      }

      var renew = await handle.RenewAsync();
      var upgrade = await handle.UpgradeToWriteAsync();
      var downgrade = await handle.DowngradeToReadAsync();

      await Assert.That(renew.Failed).IsTrue();
      await Assert.That(renew.Error.Code).IsEqualTo(LeaseErrorCode.LeaseLost);
      await Assert.That(upgrade.Failed).IsTrue();
      await Assert.That(downgrade.Failed).IsTrue();
      await handle.DisposeAsync();
   }

   [Test]
   [Arguments(0L)]
   [Arguments(-1L)]
   [Arguments(-10_000_000L)]
   public async Task HandleRenewRejectsNonPositiveDurationWithoutLosingLease(long ticks)
   {
      await using var mgr = LeaseManager.CreateBuilder().WithOwnerId("bad-renew").WithAutoRenew(false).Build();
      var res = LeaseResource.Global("bad-renew-ttl");
      await using var handle = (await mgr.AcquireAsync(res)).Success!;

      var badRenew = await handle.RenewAsync(TimeSpan.FromTicks(ticks));
      var goodRenew = await handle.RenewAsync(TimeSpan.FromSeconds(10));

      await Assert.That(badRenew.Failed).IsTrue();
      await Assert.That(badRenew.Error.Code).IsEqualTo(LeaseErrorCode.InvalidOptions);
      await Assert.That(goodRenew.IsSuccess).IsTrue();
      await Assert.That(handle.IsLost).IsFalse();
   }

   [Test]
   [Arguments((byte)0)]
   [Arguments((byte)3)]
   [Arguments((byte)99)]
   [Arguments((byte)255)]
   public async Task RestoreBinarySnapshotRejectsUnsupportedFormatVersionsWithoutMutatingStore(byte badVersion)
   {
      await using var source = new InMemoryLeaseStore();
      _ = source.TryAcquire(new LeaseAcquireRequest(LeaseResource.Global("src"), LeaseMode.Exclusive, "o", "l", TimeSpan.FromMinutes(5)));
      using var exported = source.ExportBinarySnapshot();
      var bytes = exported.Span.ToArray();
      bytes[4] = badVersion;

      await using var target = new InMemoryLeaseStore();
      var sentinel = LeaseResource.Global("keep-me");
      _ = target.TryAcquire(new LeaseAcquireRequest(sentinel, LeaseMode.Exclusive, "k", "lk", TimeSpan.FromMinutes(5)));

      var restored = target.RestoreBinarySnapshot(bytes);
      await Assert.That(restored.Failed).IsTrue();
      await Assert.That(restored.Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
      await Assert.That((await target.InspectAsync(sentinel)).Success!.Count).IsEqualTo(1);
   }

   [Test]
   [Arguments(-1)]
   [Arguments(int.MinValue)]
   [Arguments(500_000)]
   [Arguments(int.MaxValue)]
   public async Task RestoreBinarySnapshotRejectsHostileResourceCounts(int hostileCount)
   {
      var payload = BuildSnapshotHeaderWithCount(hostileCount);
      await using var target = new InMemoryLeaseStore();
      var result = target.RestoreBinarySnapshot(payload);

      await Assert.That(result.Failed).IsTrue();
      await Assert.That(result.Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
   }

   [Test]
   [Arguments((byte)0)]
   [Arguments((byte)4)]
   [Arguments((byte)255)]
   public async Task RestoreBinarySnapshotRejectsInvalidHolderModeByte(byte badMode)
   {
      var payload = BuildSnapshotWithSingleHolderMode(badMode);
      await using var target = new InMemoryLeaseStore();
      var result = target.RestoreBinarySnapshot(payload);

      await Assert.That(result.Failed).IsTrue();
      await Assert.That(result.Error.Code).IsEqualTo(LeaseErrorCode.CorruptedData);
   }

   [Test]
   [MatrixDataSource]
   public async Task DescriptorOptionMergingRespectsCallOverridesOverDefaults(
      [Matrix(5, 30)] int defaultTtlSeconds,
      [Matrix(null, 12)] int? overrideTtlSeconds,
      [Matrix(false, true)] bool autoRenew)
   {
      var clock = new FakeTimeProvider(new DateTimeOffset(2026, 10, 1, 0, 0, 0, TimeSpan.Zero));
      await using var mgr = LeaseManager.CreateBuilder()
         .WithOwnerId("desc-opt")
         .UseTimeProvider(clock)
         .WithDefaultTtl(TimeSpan.FromSeconds(60))
         .WithAutoRenew(false)
         .Build();

      var descriptor = new LeaseDescriptor(
         LeaseResource.Global("desc-merge"),
         LeaseMode.Exclusive,
         1,
         TimeSpan.FromSeconds(defaultTtlSeconds),
         TimeSpan.FromSeconds(2));

      var opts = new LeaseAcquireOptions(
         Ttl: overrideTtlSeconds.HasValue ? TimeSpan.FromSeconds(overrideTtlSeconds.Value) : null,
         AutoRenew: autoRenew);

      await using var lease = (await descriptor.AcquireAsync(mgr, opts)).Success!;
      var expectedSeconds = overrideTtlSeconds ?? defaultTtlSeconds;

      await Assert.That(lease.ExpiresAtUtc).IsEqualTo(clock.GetUtcNow().AddSeconds(expectedSeconds));
   }

   [Test]
   public async Task LeaseBuilderValidatesNullAndWhitespaceArgumentsEagerly()
   {
      var builder = LeaseManager.CreateBuilder();

      await Assert.That(() => builder.UseStore((ILeaseStore)null!)).Throws<ArgumentNullException>();
      await Assert.That(() => builder.UseStore((Func<IServiceProvider?, TimeProvider, ILeaseStore>)null!)).Throws<ArgumentNullException>();
      await Assert.That(() => builder.UseNotificationBus((ILeaseNotificationBus)null!)).Throws<ArgumentNullException>();
      await Assert.That(() => builder.UseNotificationBus((Func<IServiceProvider?, TimeProvider, ILeaseNotificationBus>)null!)).Throws<ArgumentNullException>();
      await Assert.That(() => builder.WithOwnerId("")).Throws<ArgumentException>();
      await Assert.That(() => builder.WithOwnerId("   ")).Throws<ArgumentException>();
      await Assert.That(() => builder.UseTimeProvider(null!)).Throws<ArgumentNullException>();
      await Assert.That(() => builder.AddObserver((ILeaseObserver)null!)).Throws<ArgumentNullException>();
      await Assert.That(() => builder.AddObserver((Func<IServiceProvider?, ILeaseObserver>)null!)).Throws<ArgumentNullException>();
   }

   [Test]
   public async Task MultiLeaseHandleCancelsLinkedLostTokenWhenAnyConstituentLeaseIsLost()
   {
      await using var store = new InMemoryLeaseStore();
      await using var mgr = LeaseManager.CreateBuilder()
         .WithOwnerId("multi-loss")
         .UseStore(store)
         .WithDefaultTtl(TimeSpan.FromMilliseconds(160))
         .WithAutoRenew(true, renewRatio: 0.35)
         .WithExpirySafetyMargin(TimeSpan.FromMilliseconds(20))
         .Build();

      var r1 = LeaseResource.Entity("acc", "1");
      var r2 = LeaseResource.Entity("acc", "2");

      await using var multi = (await mgr.AcquireAllAsync([r2, r1])).Success!;
      await Assert.That(multi.IsLost).IsFalse();

      await mgr.ForceRevokeAsync(r2);

      var deadline = Environment.TickCount64 + 2_000;

      while (!multi.LostToken.IsCancellationRequested && Environment.TickCount64 < deadline)
      {
         await Task.Delay(15);
      }

      await Assert.That(multi.LostToken.IsCancellationRequested).IsTrue();
      await Assert.That(multi.IsLost).IsTrue();
   }

   private static byte[] BuildSnapshotHeaderWithCount(int resourceCount)
   {
      Span<byte> initial = stackalloc byte[32];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteBytes("BSKL"u8);
         writer.WriteByte(1);
         writer.WriteLittleEndian(resourceCount);
         return writer.WrittenSpan.ToArray();
      }
      finally
      {
         writer.Dispose();
      }
   }

   private static byte[] BuildSnapshotWithSingleHolderMode(byte rawMode)
   {
      Span<byte> initial = stackalloc byte[256];
      var writer = new ByteWriter(initial);

      try
      {
         writer.WriteBytes("BSKL"u8);
         writer.WriteByte(1);
         writer.WriteLittleEndian(1);
         LeaseBinaryCodec.WriteResource(ref writer, LeaseResource.Global("bad"));
         writer.WriteLittleEndian(1UL);
         writer.WriteLittleEndian(1);
         LeaseBinaryCodec.WriteUtf8String(ref writer, "owner");
         LeaseBinaryCodec.WriteUtf8String(ref writer, "lease");
         writer.WriteByte(rawMode);
         writer.WriteLittleEndian(1UL);
         writer.WriteLittleEndian(DateTimeOffset.UtcNow.UtcTicks);
         writer.WriteLittleEndian(DateTimeOffset.UtcNow.AddMinutes(1).UtcTicks);
         writer.WriteLittleEndian(1);
         LeaseBinaryCodec.WriteUtf8String(ref writer, null);
         return writer.WrittenSpan.ToArray();
      }
      finally
      {
         writer.Dispose();
      }
   }
}
