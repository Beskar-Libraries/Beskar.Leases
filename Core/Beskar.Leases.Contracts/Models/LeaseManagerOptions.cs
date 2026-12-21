using System.Globalization;

namespace Beskar.Leases.Contracts.Models;

/// <summary>
/// Global configuration defaults for <see cref="Interfaces.ILeaseManager"/> implementations.
/// </summary>
public sealed class LeaseManagerOptions
{
   /// <summary>Gets or sets the logical cluster node or worker identifier stamped onto acquired leases.</summary>
   public string OwnerId { get; set; } = $"{Environment.MachineName}-{Environment.ProcessId.ToString(CultureInfo.InvariantCulture)}";

   /// <summary>Gets or sets the default lease time-to-live. Defaults to 30 seconds.</summary>
   public TimeSpan DefaultTtl { get; set; } = TimeSpan.FromSeconds(30);

   /// <summary>Gets or sets the default wait timeout when calling blocking <see cref="Interfaces.ILeaseManager.AcquireAsync"/>. Defaults to 10 seconds.</summary>
   public TimeSpan DefaultAcquireTimeout { get; set; } = TimeSpan.FromSeconds(10);

   /// <summary>Gets or sets a value indicating whether acquired leases automatically renew via a background heartbeat by default.</summary>
   public bool AutoRenew { get; set; } = true;

   /// <summary>Gets or sets the fraction of TTL elapsed before each automatic heartbeat renewal (clamped to [0.2, 0.75]). Defaults to 0.45.</summary>
   public double RenewRatio { get; set; } = 0.45;

   /// <summary>Gets or sets the base polling interval used on stores without native push wakeups. Defaults to 15 ms.</summary>
   public TimeSpan PollingInterval { get; set; } = TimeSpan.FromMilliseconds(15);

   /// <summary>Gets or sets the upper polling backoff cap. Defaults to 100 ms.</summary>
   public TimeSpan MaxPollingInterval { get; set; } = TimeSpan.FromMilliseconds(100);

   /// <summary>
   /// Gets or sets a hard-expiry safety margin before <see cref="Interfaces.ILeaseHandle.ExpiresAtUtc"/> at which
   /// <see cref="Interfaces.ILeaseHandle.LostToken"/> is proactively canceled if renewal has not succeeded. Defaults to zero.
   /// </summary>
   public TimeSpan ExpirySafetyMargin { get; set; } = TimeSpan.Zero;
}
