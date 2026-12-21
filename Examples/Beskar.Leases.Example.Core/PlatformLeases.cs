using Beskar.Leases.Contracts.Attributes;

namespace Beskar.Leases.Example.Core;

[LeaseCatalog(Prefix = "platform")]
[GlobalLease("NightlyReconcile", TtlSeconds = 60, AcquireTimeoutSeconds = 5)]
[KeyedLease("Order", TtlSeconds = 30, AcquireTimeoutSeconds = 5)]
[TableLease("OrdersTable", Schema = "public", Table = "orders", TtlSeconds = 60, AcquireTimeoutSeconds = 5)]
[SemaphoreLease("StripeWorkers", 3, TtlSeconds = 30, AcquireTimeoutSeconds = 5)]
[TenantLease("Seats", TtlSeconds = 30, AcquireTimeoutSeconds = 5)]
[PartitionLease("OrderEvents", Stream = "orders", TtlSeconds = 30, AcquireTimeoutSeconds = 5)]
[LeaderElectionLease("CronScheduler", LeaseDurationSeconds = 5, RetryIntervalMilliseconds = 20)]
public static partial class PlatformLeases;
