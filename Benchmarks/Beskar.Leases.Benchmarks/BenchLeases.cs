using Beskar.Leases.Contracts.Attributes;

namespace Beskar.Leases.Benchmarks;

[LeaseCatalog(Prefix = "bench")]
[GlobalLease("GlobalSync", TtlSeconds = 30)]
[KeyedLease("Order", TtlSeconds = 30)]
[TableLease("OrdersTable", Schema = "public", Table = "orders", TtlSeconds = 30)]
[SemaphoreLease("Workers", 8, TtlSeconds = 30)]
[PartitionLease("Shard", Stream = "events", TtlSeconds = 30)]
public static partial class BenchLeases;
