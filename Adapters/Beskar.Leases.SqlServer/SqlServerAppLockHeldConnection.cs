using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Primitives;
using Microsoft.Data.SqlClient;

namespace Beskar.Leases.SqlServer;

internal sealed class SqlServerAppLockHeldConnection
{
   public SemaphoreSlim Gate { get; } = new(1, 1);
   public bool Released { get; set; }

   public required SqlConnection Connection { get; init; }
   public required LeaseResource Resource { get; init; }

   public required string AppLockResourceName { get; init; }
   public required LeaseMode Mode { get; set; }
   public required string OwnerId { get; init; }
   public required string LeaseId { get; init; }

   public required FencingToken FencingToken { get; set; }
   public required DateTimeOffset AcquiredAtUtc { get; init; }
   public required DateTimeOffset ExpiresAtUtc { get; set; }

   public string? Metadata { get; init; }
}
