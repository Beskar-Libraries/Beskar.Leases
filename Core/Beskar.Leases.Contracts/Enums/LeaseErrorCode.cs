using Beskar.Memory.Code.EnumGenerator.Attributes;

namespace Beskar.Leases.Contracts.Enums;

/// <summary>
/// Machine-readable error categories returned by distributed lease operations.
/// </summary>
[FastEnum]
public enum LeaseErrorCode : byte
{
   /// <summary>No error occurred.</summary>
   None = 0,

   /// <summary>The target resource scope or key is empty, contains control characters, or exceeds configured bounds.</summary>
   InvalidResource = 1,

   /// <summary>The lease owner or lease identifier is empty, contains control characters, or exceeds configured bounds.</summary>
   InvalidOwner = 2,

   /// <summary>Supplied lease TTL, timeout, metadata, mode, or semaphore concurrency limit is out of valid range.</summary>
   InvalidOptions = 3,

   /// <summary>The resource is currently held in an incompatible mode or at maximum semaphore capacity.</summary>
   AlreadyHeld = 4,

   /// <summary>Waiting to acquire the lease exceeded the configured acquisition timeout.</summary>
   Timeout = 5,

   /// <summary>The lease expired, was force-revoked, or was superseded by a newer fencing token.</summary>
   LeaseLost = 6,

   /// <summary>The target consensus node is not currently the cluster leader.</summary>
   NotLeader = 7,

   /// <summary>The backing lease store is unavailable or failed to execute the operation.</summary>
   StoreUnavailable = 8,

   /// <summary>Stored or transmitted binary lease state failed validation.</summary>
   CorruptedData = 9,

   /// <summary>The backing lease store or manager has been disposed.</summary>
   StoreDisposed = 10,

   /// <summary>Upgrading a shared reader lease to exclusive failed because other readers are active.</summary>
   UpgradeBlocked = 11,

   /// <summary>Requested lock mode upgrade or downgrade is not valid for the current lease mode.</summary>
   InvalidModeTransition = 12
}
