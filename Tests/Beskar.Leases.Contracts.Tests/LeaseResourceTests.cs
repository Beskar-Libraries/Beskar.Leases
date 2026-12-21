using System.Globalization;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Beskar.Leases.Contracts.Tests;

public sealed class LeaseResourceTests
{
   [Test]
   public async Task AllFactoryMethodsPopulateExpectedKindScopeKeyAndCanonicalString()
   {
      var guid = Guid.Parse("01234567-89ab-cdef-0123-456789abcdef");

      var global = LeaseResource.Global("nightly");
      var entityStr = LeaseResource.Entity("order", "ord-1");
      var entityGuid = LeaseResource.Entity("order", guid);
      var entityLong = LeaseResource.Entity("order", 9_876_543_210L);
      var entityInt = LeaseResource.Entity("order", 42);
      var tableDefault = LeaseResource.Table("orders");
      var tableSchema = LeaseResource.Table("billing", "invoices");
      var tableRow = LeaseResource.TableRow("billing", "invoices", "row-9");
      var partition = LeaseResource.Partition("events", 7);
      var tenant = LeaseResource.Tenant("acme", "seats");
      var custom = LeaseResource.Custom("workflow", "step-3");

      await Assert.That(global.ToCanonicalKey()).IsEqualTo("Global:global:nightly");
      await Assert.That(entityStr.ToCanonicalKey()).IsEqualTo("Entity:order:ord-1");
      await Assert.That(entityGuid.ToCanonicalKey()).IsEqualTo("Entity:order:0123456789abcdef0123456789abcdef");
      await Assert.That(entityLong.ToCanonicalKey()).IsEqualTo("Entity:order:9876543210");
      await Assert.That(entityInt.ToCanonicalKey()).IsEqualTo("Entity:order:42");
      await Assert.That(tableDefault.ToCanonicalKey()).IsEqualTo("Table:public:orders");
      await Assert.That(tableSchema.ToCanonicalKey()).IsEqualTo("Table:billing:invoices");
      await Assert.That(tableRow.ToCanonicalKey()).IsEqualTo("TableRow:billing.invoices:row-9");
      await Assert.That(partition.ToCanonicalKey()).IsEqualTo("Partition:events:7");
      await Assert.That(tenant.ToCanonicalKey()).IsEqualTo("Tenant:acme:seats");
      await Assert.That(custom.ToCanonicalKey()).IsEqualTo("Custom:workflow:step-3");
   }

   [Test]
   [Arguments(LeaseResourceKind.Global, "global", "sync")]
   [Arguments(LeaseResourceKind.Entity, "order", "42")]
   [Arguments(LeaseResourceKind.Table, "public", "orders")]
   [Arguments(LeaseResourceKind.TableRow, "public.orders", "r-1")]
   [Arguments(LeaseResourceKind.Partition, "stream", "0")]
   [Arguments(LeaseResourceKind.Tenant, "tenant-a", "quota")]
   [Arguments(LeaseResourceKind.Custom, "ns", "key")]
   public async Task TryFormatMatchesToCanonicalKeyAndRejectsUndersizedBuffers(
      LeaseResourceKind kind,
      string scope,
      string key)
   {
      var resource = new LeaseResource(kind, scope, key);
      var canonical = resource.ToCanonicalKey();

      var exact = new char[canonical.Length];
      var oversized = new char[canonical.Length + 8];
      var undersized = new char[canonical.Length - 1];

      var exactOk = resource.TryFormat(exact, out var exactWritten, default, CultureInfo.InvariantCulture);
      var overOk = resource.TryFormat(oversized, out var overWritten, default, CultureInfo.InvariantCulture);
      var underOk = resource.TryFormat(undersized, out var underWritten, default, CultureInfo.InvariantCulture);

      await Assert.That(exactOk).IsTrue();
      await Assert.That(exactWritten).IsEqualTo(canonical.Length);
      await Assert.That(new string(exact)).IsEqualTo(canonical);
      await Assert.That(overOk).IsTrue();
      await Assert.That(overWritten).IsEqualTo(canonical.Length);
      await Assert.That(new string(oversized[..overWritten])).IsEqualTo(canonical);
      await Assert.That(underOk).IsFalse();
      await Assert.That(underWritten).IsEqualTo(0);
      await Assert.That(resource.ToString()).IsEqualTo(canonical);
      await Assert.That(resource.ToString(null, CultureInfo.InvariantCulture)).IsEqualTo(canonical);
   }

   [Test]
   [MatrixDataSource]
   public async Task CompareToDefinesStrictTotalOrderAcrossKinds(
      [Matrix(LeaseResourceKind.Global, LeaseResourceKind.Entity, LeaseResourceKind.Table, LeaseResourceKind.TableRow, LeaseResourceKind.Partition, LeaseResourceKind.Tenant, LeaseResourceKind.Custom)] LeaseResourceKind leftKind,
      [Matrix(LeaseResourceKind.Global, LeaseResourceKind.Entity, LeaseResourceKind.Table, LeaseResourceKind.TableRow, LeaseResourceKind.Partition, LeaseResourceKind.Tenant, LeaseResourceKind.Custom)] LeaseResourceKind rightKind)
   {
      var left = new LeaseResource(leftKind, "scope", "key");
      var right = new LeaseResource(rightKind, "scope", "key");

      var cmp = left.CompareTo(right);
      var reverse = right.CompareTo(left);

      await Assert.That(Math.Sign(cmp)).IsEqualTo(Math.Sign(((byte)leftKind).CompareTo((byte)rightKind)));
      await Assert.That(Math.Sign(cmp)).IsEqualTo(-Math.Sign(reverse));
      await Assert.That(left.Equals(right)).IsEqualTo(leftKind == rightKind);
   }

   [Test]
   [Arguments("a", "1", "b", "1", -1)]
   [Arguments("b", "1", "a", "1", 1)]
   [Arguments("a", "1", "a", "2", -1)]
   [Arguments("a", "2", "a", "1", 1)]
   [Arguments("a", "1", "a", "1", 0)]
   [Arguments("A", "1", "a", "1", -1)]
   public async Task CompareToOrdersOrdinallyByScopeThenKey(
      string scopeA,
      string keyA,
      string scopeB,
      string keyB,
      int expectedSign)
   {
      var a = new LeaseResource(LeaseResourceKind.Entity, scopeA, keyA);
      var b = new LeaseResource(LeaseResourceKind.Entity, scopeB, keyB);

      await Assert.That(Math.Sign(a.CompareTo(b))).IsEqualTo(expectedSign);
      await Assert.That(a.Equals(b)).IsEqualTo(expectedSign == 0);

      if (expectedSign == 0)
      {
         await Assert.That(a.GetHashCode()).IsEqualTo(b.GetHashCode());
         await Assert.That(a.ComputeHash64()).IsEqualTo(b.ComputeHash64());
      }
   }

   [Test]
   public async Task ComputeHash64IsDeterministicAndSeparatesDistinctResources()
   {
      var seen = new HashSet<ulong>();
      var resources = new List<LeaseResource>(700);

      for (var i = 0; i < 100; i++)
      {
         var suffix = i.ToString(CultureInfo.InvariantCulture);
         resources.Add(LeaseResource.Global($"g-{suffix}"));
         resources.Add(LeaseResource.Entity("order", i));
         resources.Add(LeaseResource.Table("public", $"t-{suffix}"));
         resources.Add(LeaseResource.TableRow("public", "orders", suffix));
         resources.Add(LeaseResource.Partition("events", i));
         resources.Add(LeaseResource.Tenant($"t-{suffix}", "seats"));
         resources.Add(LeaseResource.Custom("custom", suffix));
      }

      for (var i = 0; i < resources.Count; i++)
      {
         var h1 = resources[i].ComputeHash64();
         var h2 = resources[i].ComputeHash64();

         await Assert.That(h1).IsEqualTo(h2);
         seen.Add(h1);
      }

      await Assert.That(seen.Count).IsEqualTo(resources.Count);
   }

   [Test]
   public async Task ComputeHash64DistinguishesScopeKeyBoundarySplits()
   {
      var a = LeaseResource.Custom("ab", "c");
      var b = LeaseResource.Custom("a", "bc");
      var c = new LeaseResource(LeaseResourceKind.Entity, "ab", "c");

      await Assert.That(a.ComputeHash64()).IsNotEqualTo(b.ComputeHash64());
      await Assert.That(a.ComputeHash64()).IsNotEqualTo(c.ComputeHash64());
      await Assert.That(a.Equals(b)).IsFalse();
      await Assert.That(a.Equals(c)).IsFalse();
   }

   [Test]
   public async Task ComputeHash64AndGetHashCodeHandleDefaultResourceSafely()
   {
      LeaseResource def = default;

      var hash64 = def.ComputeHash64();
      var hash32 = def.GetHashCode();

      await Assert.That(hash64).IsNotEqualTo(0UL);
      await Assert.That(def.Equals(default)).IsTrue();
      await Assert.That(hash32).IsEqualTo(default(LeaseResource).GetHashCode());
   }

   [Test]
   public async Task ComputeSha256IsDeterministicSeparatesBoundarySplitsAndHandlesLargeKeys()
   {
      var left = LeaseResource.Custom("a:b", "c");
      var right = LeaseResource.Custom("a", "b:c");
      var large = LeaseResource.Custom(new string('s', 256), new string('k', 256));

      var leftHash = left.ComputeSha256();
      var rightHash = right.ComputeSha256();
      var largeHexA = large.ComputeSha256Hex();
      var largeHexB = large.ComputeSha256Hex();

      await Assert.That(leftHash.Length).IsEqualTo(32);
      await Assert.That(leftHash.SequenceEqual(rightHash)).IsFalse();
      await Assert.That(left.ComputeSha256Hex()).IsNotEqualTo(right.ComputeSha256Hex());
      await Assert.That(largeHexA.Length).IsEqualTo(64);
      await Assert.That(largeHexA).IsEqualTo(largeHexB);
      await Assert.That(() => left.ComputeSha256(new byte[16])).Throws<ArgumentException>();
   }
}
