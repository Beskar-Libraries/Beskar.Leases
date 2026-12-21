namespace Beskar.Leases.Generator.Models;

internal readonly record struct LeaseEntrySpec(
   LeaseEntryKind Kind,
   string MemberName,
   string ScopeOrSchema,
   string KeyOrTable,
   int MaxConcurrency,
   int TtlSeconds,
   int AcquireTimeoutSeconds,
   int RetryIntervalMilliseconds);
