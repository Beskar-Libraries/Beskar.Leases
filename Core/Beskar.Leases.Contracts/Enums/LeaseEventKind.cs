using Beskar.Memory.Code.EnumGenerator.Attributes;

namespace Beskar.Leases.Contracts.Enums;

/// <summary>
/// Structured lifecycle event categories emitted by lease managers and leader elections.
/// </summary>
[FastEnum]
public enum LeaseEventKind : byte
{
   /// <summary>A lease was acquired.</summary>
   Acquired = 1,

   /// <summary>An immediate acquisition attempt encountered contention.</summary>
   Contended = 2,

   /// <summary>Waiting to acquire a lease timed out.</summary>
   TimedOut = 3,

   /// <summary>An active lease was renewed by manual call or background heartbeat.</summary>
   Renewed = 4,

   /// <summary>An active lease was cleanly released.</summary>
   Released = 5,

   /// <summary>An active lease was lost due to expiration, revocation, or renewal failure.</summary>
   Lost = 6,

   /// <summary>An administrator force-revoked one or more lease holders on a resource.</summary>
   ForceRevoked = 7,

   /// <summary>A node acquired leadership in a leader election.</summary>
   LeaderElected = 8,

   /// <summary>A leader stepped down or lost leadership.</summary>
   LeaderSteppedDown = 9,

   /// <summary>A backing store error occurred.</summary>
   StoreError = 10,

   /// <summary>A shared reader lease was atomically upgraded to exclusive.</summary>
   Upgraded = 11,

   /// <summary>An exclusive lease was atomically downgraded to a shared reader lease.</summary>
   Downgraded = 12,

   /// <summary>All active leases belonging to an owner were bulk-revoked.</summary>
   OwnerRevoked = 13,

   /// <summary>An active lease was re-entered on the same logical async execution flow.</summary>
   Reentered = 14
}
