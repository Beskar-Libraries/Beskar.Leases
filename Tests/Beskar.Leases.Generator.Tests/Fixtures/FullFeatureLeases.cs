using Beskar.Leases.Contracts.Attributes;

namespace Beskar.Leases.Generator.Tests.Fixtures;

[LeaseCatalog(Prefix = "gen")]
[GlobalLease("NightlySync", TtlSeconds = 45, AcquireTimeoutSeconds = 3)]
[KeyedLease("Order", TtlSeconds = 20, AcquireTimeoutSeconds = 2)]
[TableLease("OrdersTable", Schema = "sales", Table = "orders", TtlSeconds = 60, AcquireTimeoutSeconds = 4)]
[SemaphoreLease("ApiWorkers", 3, TtlSeconds = 15, AcquireTimeoutSeconds = 2)]
[TenantLease("Quota", TtlSeconds = 30, AcquireTimeoutSeconds = 5)]
[PartitionLease("Events", Stream = "order-events", TtlSeconds = 25, AcquireTimeoutSeconds = 3)]
[LeaderElectionLease("Scheduler", LeaseDurationSeconds = 10, RetryIntervalMilliseconds = 50)]
public static partial class FullFeatureLeases;
