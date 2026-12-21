using Beskar.Leases.Contracts.Enums;

namespace Beskar.Leases.Contracts.Primitives;

/// <summary>
/// Structured error value returned by lease store and manager operations.
/// </summary>
/// <param name="Code">Machine-readable failure category.</param>
/// <param name="Message">Concise diagnostic message.</param>
public readonly record struct LeaseError(LeaseErrorCode Code, string Message)
{
   /// <summary>Creates a lease error with the specified code and message.</summary>
   public static LeaseError Create(LeaseErrorCode code, string message)
      => new(code, message);

   /// <summary>Creates an <see cref="LeaseErrorCode.InvalidResource"/> error.</summary>
   public static LeaseError InvalidResource(string message)
      => new(LeaseErrorCode.InvalidResource, message);

   /// <summary>Creates an <see cref="LeaseErrorCode.InvalidOwner"/> error.</summary>
   public static LeaseError InvalidOwner(string message)
      => new(LeaseErrorCode.InvalidOwner, message);

   /// <summary>Creates an <see cref="LeaseErrorCode.InvalidOptions"/> error.</summary>
   public static LeaseError InvalidOptions(string message)
      => new(LeaseErrorCode.InvalidOptions, message);

   /// <summary>Creates an <see cref="LeaseErrorCode.AlreadyHeld"/> error.</summary>
   public static LeaseError AlreadyHeld(LeaseResource resource)
      => new(LeaseErrorCode.AlreadyHeld, $"Lease resource '{resource}' is currently held.");

   /// <summary>Creates a <see cref="LeaseErrorCode.Timeout"/> error.</summary>
   public static LeaseError Timeout(LeaseResource resource)
      => new(LeaseErrorCode.Timeout, $"Timed out waiting to acquire lease '{resource}'.");

   /// <summary>Creates a <see cref="LeaseErrorCode.LeaseLost"/> error.</summary>
   public static LeaseError LeaseLost(LeaseResource resource)
      => new(LeaseErrorCode.LeaseLost, $"Lease '{resource}' expired, was revoked, or was superseded by a newer fencing token.");

   /// <summary>Creates a <see cref="LeaseErrorCode.NotLeader"/> error.</summary>
   public static LeaseError NotLeader(string? leaderId = null)
      => string.IsNullOrEmpty(leaderId)
         ? new(LeaseErrorCode.NotLeader, "Node is not the current Raft leader.")
         : new(LeaseErrorCode.NotLeader, $"Node is not the current Raft leader (leader is '{leaderId}').");

   /// <summary>Creates a <see cref="LeaseErrorCode.StoreUnavailable"/> error.</summary>
   public static LeaseError StoreUnavailable(string message)
      => new(LeaseErrorCode.StoreUnavailable, message);

   /// <summary>Creates a <see cref="LeaseErrorCode.CorruptedData"/> error.</summary>
   public static LeaseError CorruptedData(string message)
      => new(LeaseErrorCode.CorruptedData, message);

   /// <summary>Creates a <see cref="LeaseErrorCode.StoreDisposed"/> error.</summary>
   public static LeaseError StoreDisposed()
      => new(LeaseErrorCode.StoreDisposed, "The lease store has been disposed.");

   /// <summary>Creates an <see cref="LeaseErrorCode.UpgradeBlocked"/> error.</summary>
   public static LeaseError UpgradeBlocked(LeaseResource resource)
      => new(LeaseErrorCode.UpgradeBlocked, $"Cannot upgrade reader lease '{resource}' to exclusive while other readers are active.");

   /// <summary>Creates an <see cref="LeaseErrorCode.InvalidModeTransition"/> error.</summary>
   public static LeaseError InvalidModeTransition(string message)
      => new(LeaseErrorCode.InvalidModeTransition, message);

   /// <inheritdoc />
   public override string ToString() => $"{Code.ToFastString()}: {Message}";
}
