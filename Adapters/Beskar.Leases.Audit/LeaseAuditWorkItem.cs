using Beskar.Leases.Contracts.Models;

namespace Beskar.Leases.Audit;

internal readonly record struct LeaseAuditWorkItem(
   LeaseEvent Event,
   string ActorId,
   string ScopeId,
   TaskCompletionSource? FlushBarrier);
