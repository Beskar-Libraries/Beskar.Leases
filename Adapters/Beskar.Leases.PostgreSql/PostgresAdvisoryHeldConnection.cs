using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Primitives;
using Npgsql;

namespace Beskar.Leases.PostgreSql;

internal sealed class PostgresAdvisoryHeldConnection
{
   public SemaphoreSlim Gate { get; } = new(1, 1);
   public bool Released { get; set; }

   public required NpgsqlConnection Connection { get; init; }
   public required LeaseResource Resource { get; init; }
   public required LeaseMode Mode { get; set; }

   public required long AdvisoryKey { get; init; }
   public required string OwnerId { get; init; }
   public required string LeaseId { get; init; }

   public required FencingToken FencingToken { get; set; }
   public required DateTimeOffset AcquiredAtUtc { get; init; }
   public required DateTimeOffset ExpiresAtUtc { get; set; }

   public string? Metadata { get; init; }
}
