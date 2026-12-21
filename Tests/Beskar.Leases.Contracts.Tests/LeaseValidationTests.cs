using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Contracts.Tests;

public sealed class LeaseValidationTests
{
   [Test]
   [Arguments((byte)0)]
   [Arguments((byte)8)]
   [Arguments((byte)99)]
   [Arguments((byte)255)]
   public async Task ValidateResourceRejectsOutOfRangeKinds(byte rawKind)
   {
      var res = new LeaseResource((LeaseResourceKind)rawKind, "scope", "key");
      var validation = LeaseValidation.ValidateResource(res);

      await Assert.That(validation.Failed).IsTrue();
      await Assert.That(validation.Error.Code).IsEqualTo(LeaseErrorCode.InvalidResource);
   }

   [Test]
   [Arguments(LeaseResourceKind.Global)]
   [Arguments(LeaseResourceKind.Entity)]
   [Arguments(LeaseResourceKind.Table)]
   [Arguments(LeaseResourceKind.TableRow)]
   [Arguments(LeaseResourceKind.Partition)]
   [Arguments(LeaseResourceKind.Tenant)]
   [Arguments(LeaseResourceKind.Custom)]
   public async Task ValidateResourceAcceptsAllValidKindsAtBoundaryLengths(LeaseResourceKind kind)
   {
      var maxScope = new string('s', LeaseValidation.MaxSegmentLength);
      var maxKey = new string('k', LeaseValidation.MaxSegmentLength);

      var singleChar = LeaseValidation.ValidateResource(new LeaseResource(kind, "a", "b"));
      var maxLen = LeaseValidation.ValidateResource(new LeaseResource(kind, maxScope, maxKey));

      await Assert.That(singleChar.IsSuccess).IsTrue();
      await Assert.That(maxLen.IsSuccess).IsTrue();
   }

   [Test]
   [Arguments(null, "k")]
   [Arguments("", "k")]
   [Arguments("   ", "k")]
   [Arguments("s\0", "k")]
   [Arguments("s\n", "k")]
   [Arguments("s\r", "k")]
   [Arguments("s\t", "k")]
   [Arguments("s\x1F", "k")]
   [Arguments("s\x7F", "k")]
   [Arguments("s", null)]
   [Arguments("s", "")]
   [Arguments("s", "   ")]
   [Arguments("s", "k\0")]
   [Arguments("s", "k\n")]
   [Arguments("s", "k\r")]
   [Arguments("s", "k\t")]
   [Arguments("s", "k\x07")]
   [Arguments("s", "k\x7F")]
   public async Task ValidateResourceRejectsNullEmptyWhitespaceAndControlCharacters(string? scope, string? key)
   {
      var validation = LeaseValidation.ValidateResource(new LeaseResource(LeaseResourceKind.Entity, scope!, key!));

      await Assert.That(validation.Failed).IsTrue();
      await Assert.That(validation.Error.Code).IsEqualTo(LeaseErrorCode.InvalidResource);
   }

   [Test]
   public async Task ValidateResourceRejectsOverlengthScopeAndKey()
   {
      var overScope = LeaseValidation.ValidateResource(new LeaseResource(LeaseResourceKind.Entity, new string('a', LeaseValidation.MaxSegmentLength + 1), "k"));
      var overKey = LeaseValidation.ValidateResource(new LeaseResource(LeaseResourceKind.Entity, "s", new string('a', LeaseValidation.MaxSegmentLength + 1)));

      await Assert.That(overScope.Failed).IsTrue();
      await Assert.That(overScope.Error.Code).IsEqualTo(LeaseErrorCode.InvalidResource);
      await Assert.That(overKey.Failed).IsTrue();
      await Assert.That(overKey.Error.Code).IsEqualTo(LeaseErrorCode.InvalidResource);
   }

   [Test]
   [Arguments("a:b", "c")]
   [Arguments("a", "b:c")]
   [Arguments(":", "key")]
   [Arguments("scope", ":")]
   public async Task ValidateResourceRejectsColonsInScopeAndKey(string scope, string key)
   {
      var validation = LeaseValidation.ValidateResource(new LeaseResource(LeaseResourceKind.Custom, scope, key));

      await Assert.That(validation.Failed).IsTrue();
      await Assert.That(validation.Error.Code).IsEqualTo(LeaseErrorCode.InvalidResource);
   }

   [Test]
   [Arguments(long.MinValue, false)]
   [Arguments(-1L, false)]
   [Arguments(0L, true)]
   [Arguments(3155378975999999999L, true)]
   [Arguments(3155378976000000000L, false)]
   [Arguments(long.MaxValue, false)]
   public async Task IsValidUtcTicksEnforcesDateTimeOffsetBounds(long ticks, bool expected)
   {
      await Assert.That(LeaseValidation.IsValidUtcTicks(ticks)).IsEqualTo(expected);
   }

   [Test]
   [Arguments((byte)0, true)]
   [Arguments((byte)12, true)]
   [Arguments((byte)13, false)]
   [Arguments((byte)255, false)]
   public async Task IsValidErrorCodeEnforcesDefinedEnumRange(byte rawCode, bool expected)
   {
      await Assert.That(LeaseValidation.IsValidErrorCode(rawCode)).IsEqualTo(expected);
   }

   [Test]
   [Arguments(null)]
   [Arguments("")]
   [Arguments("   ")]
   [Arguments("node\0")]
   [Arguments("node\n")]
   [Arguments("node\r")]
   [Arguments("node\t")]
   [Arguments("node\x1B")]
   [Arguments("node\x7F")]
   public async Task ValidateOwnerIdRejectsInvalidValues(string? ownerId)
   {
      var validation = LeaseValidation.ValidateOwnerId(ownerId!);

      await Assert.That(validation.Failed).IsTrue();
      await Assert.That(validation.Error.Code).IsEqualTo(LeaseErrorCode.InvalidOwner);
   }

   [Test]
   [Arguments(1, true)]
   [Arguments(64, true)]
   [Arguments(128, true)]
   [Arguments(129, false)]
   [Arguments(256, false)]
   public async Task ValidateOwnerIdEnforcesMaxIdentifierLength(int length, bool expectedValid)
   {
      var validation = LeaseValidation.ValidateOwnerId(new string('o', length));

      await Assert.That(validation.IsSuccess).IsEqualTo(expectedValid);
   }

   [Test]
   [Arguments(-10000L, false)]
   [Arguments(-1L, false)]
   [Arguments(0L, false)]
   [Arguments(1L, true)]
   [Arguments(TimeSpan.TicksPerSecond, true)]
   [Arguments(long.MaxValue, true)]
   public async Task ValidateTtlEnforcesStrictlyPositiveDuration(long ticks, bool expectedValid)
   {
      var validation = LeaseValidation.ValidateTtl(TimeSpan.FromTicks(ticks));

      await Assert.That(validation.IsSuccess).IsEqualTo(expectedValid);

      if (!expectedValid)
      {
         await Assert.That(validation.Error.Code).IsEqualTo(LeaseErrorCode.InvalidOptions);
      }
   }

   [Test]
   [Arguments(-1, true)]
   [Arguments(0, true)]
   [Arguments(1, true)]
   [Arguments(1024, true)]
   [Arguments(1025, false)]
   [Arguments(4096, false)]
   public async Task ValidateMetadataEnforcesMaxMetadataLength(int length, bool expectedValid)
   {
      var metadata = length < 0 ? null : new string('m', length);
      var validation = LeaseValidation.ValidateMetadata(metadata);

      await Assert.That(validation.IsSuccess).IsEqualTo(expectedValid);

      if (!expectedValid)
      {
         await Assert.That(validation.Error.Code).IsEqualTo(LeaseErrorCode.InvalidOptions);
      }
   }

   [Test]
   [Arguments((byte)0, LeaseErrorCode.InvalidOptions)]
   [Arguments((byte)4, LeaseErrorCode.InvalidOptions)]
   [Arguments((byte)255, LeaseErrorCode.InvalidOptions)]
   public async Task ValidateAcquireParametersRejectsInvalidModes(byte rawMode, LeaseErrorCode expected)
   {
      var result = LeaseValidation.ValidateAcquireParameters(
         LeaseResource.Global("g"),
         (LeaseMode)rawMode,
         "owner-1",
         "lease-1",
         TimeSpan.FromSeconds(10),
         1);

      await Assert.That(result.Failed).IsTrue();
      await Assert.That(result.Error.Code).IsEqualTo(expected);
   }

   [Test]
   [MatrixDataSource]
   public async Task ValidateAcquireParametersChecksSemaphoreConcurrencyBounds(
      [Matrix(LeaseMode.Exclusive, LeaseMode.Read, LeaseMode.Semaphore)] LeaseMode mode,
      [Matrix(-5, 0, 1, 8)] int maxConcurrency)
   {
      var result = LeaseValidation.ValidateAcquireParameters(
         LeaseResource.Global("g"),
         mode,
         "owner-1",
         "lease-1",
         TimeSpan.FromSeconds(10),
         maxConcurrency);

      var expectedSuccess = mode != LeaseMode.Semaphore || maxConcurrency >= 1;
      await Assert.That(result.IsSuccess).IsEqualTo(expectedSuccess);
   }

   [Test]
   [Arguments(null)]
   [Arguments("")]
   [Arguments("   ")]
   [Arguments("id\0bad")]
   [Arguments("id\nbad")]
   public async Task ValidateAcquireParametersRejectsInvalidLeaseId(string? leaseId)
   {
      var result = LeaseValidation.ValidateAcquireParameters(
         LeaseResource.Global("g"),
         LeaseMode.Exclusive,
         "owner-1",
         leaseId!,
         TimeSpan.FromSeconds(10),
         1);

      await Assert.That(result.Failed).IsTrue();
      await Assert.That(result.Error.Code).IsEqualTo(LeaseErrorCode.InvalidOwner);
   }

   [Test]
   public async Task ValidateAcquireParametersRejectsOverlengthLeaseIdAndMetadata()
   {
      var longLease = LeaseValidation.ValidateAcquireParameters(
         LeaseResource.Global("g"),
         LeaseMode.Exclusive,
         "owner-1",
         new string('l', LeaseValidation.MaxIdentifierLength + 1),
         TimeSpan.FromSeconds(10),
         1);

      var longMeta = LeaseValidation.ValidateAcquireParameters(
         LeaseResource.Global("g"),
         LeaseMode.Exclusive,
         "owner-1",
         "lease-1",
         TimeSpan.FromSeconds(10),
         1,
         new string('x', LeaseValidation.MaxMetadataLength + 1));

      await Assert.That(longLease.Failed).IsTrue();
      await Assert.That(longLease.Error.Code).IsEqualTo(LeaseErrorCode.InvalidOwner);
      await Assert.That(longMeta.Failed).IsTrue();
      await Assert.That(longMeta.Error.Code).IsEqualTo(LeaseErrorCode.InvalidOptions);
   }
}
