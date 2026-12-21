using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Memory.Results;

namespace Beskar.Leases.Contracts.Interfaces;

/// <summary>
/// Active distributed lease handle carrying its monotonic <see cref="FencingToken"/>, automatic renewal heartbeat,
/// and a <see cref="LostToken"/> that cancels immediately if the lease is lost, revoked, or fails renewal.
/// Disposing releases the lease idempotently.
/// </summary>
public interface ILeaseHandle : IAsyncDisposable
{
   /// <summary>Gets the locked resource.</summary>
   public LeaseResource Resource { get; }

   /// <summary>Gets the concurrency mode under which this lease is currently held.</summary>
   public LeaseMode Mode { get; }

   /// <summary>Gets the node or worker identifier that owns this lease.</summary>
   public string OwnerId { get; }

   /// <summary>Gets the unique identifier for this specific lease grant.</summary>
   public string LeaseId { get; }

   /// <summary>Gets the strictly monotonic fencing token assigned to this lease.</summary>
   public FencingToken FencingToken { get; }

   /// <summary>Gets the UTC timestamp when this lease was acquired.</summary>
   public DateTimeOffset AcquiredAtUtc { get; }

   /// <summary>Gets the current UTC expiration timestamp (updated on renewal, upgrade, or downgrade).</summary>
   public DateTimeOffset ExpiresAtUtc { get; }

   /// <summary>
   /// Gets a <see cref="CancellationToken"/> that triggers immediately if heartbeat renewal fails,
   /// the hard-expiry safety margin is reached, the lease is revoked, or the handle is released.
   /// </summary>
   public CancellationToken LostToken { get; }

   /// <summary>Gets a value indicating whether this lease has been lost or released.</summary>
   public bool IsLost { get; }

   /// <summary>Gets the remaining validity time before <see cref="ExpiresAtUtc"/> (clamped to zero when expired or lost).</summary>
   public TimeSpan RemainingTime { get; }

   /// <summary>Returns <see langword="true"/> when <see cref="RemainingTime"/> is less than or equal to <paramref name="margin"/>.</summary>
   public bool IsExpiringSoon(TimeSpan margin);

   /// <summary>Explicitly renews this lease by <paramref name="extension"/> (or its configured TTL when omitted).</summary>
   public ValueTask<VoidResult<LeaseError>> RenewAsync(TimeSpan? extension = null, CancellationToken ct = default);

   /// <summary>
   /// Atomically upgrades an active <see cref="LeaseMode.Read"/> handle to <see cref="LeaseMode.Exclusive"/>
   /// when this holder is the sole active reader, advancing its <see cref="FencingToken"/> in place.
   /// </summary>
   public ValueTask<Result<FencingToken, LeaseError>> UpgradeToWriteAsync(TimeSpan? ttl = null, CancellationToken ct = default);

   /// <summary>
   /// Atomically downgrades an active <see cref="LeaseMode.Exclusive"/> handle to <see cref="LeaseMode.Read"/>,
   /// advancing its <see cref="FencingToken"/> and waking waiting readers.
   /// </summary>
   public ValueTask<Result<FencingToken, LeaseError>> DowngradeToReadAsync(TimeSpan? ttl = null, CancellationToken ct = default);

   /// <summary>Explicitly releases this lease and broadcasts release notifications to waiting cluster nodes.</summary>
   public ValueTask<VoidResult<LeaseError>> ReleaseAsync(CancellationToken ct = default);
}
