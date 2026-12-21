using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace Beskar.Leases.Diagnostics;

/// <summary>
/// Built-in <see cref="Meter"/> counters and histograms for monitoring distributed leases,
/// contention, heartbeat renewals, mode transitions, lease losses, and leader elections.
/// </summary>
public static class LeaseMetrics
{
   /// <summary>Meter name emitted by <c>Beskar.Leases</c>.</summary>
   public const string MeterName = "Beskar.Leases";

   private static readonly Meter Meter = new(MeterName, "11.0.0");

   private static readonly Counter<long> AcquisitionsCounter = Meter.CreateCounter<long>(
      "beskar.leases.acquisitions",
      unit: "{lease}",
      description: "Total distributed lease acquisitions.");

   private static readonly Counter<long> ContentionsCounter = Meter.CreateCounter<long>(
      "beskar.leases.contentions",
      unit: "{event}",
      description: "Total contended acquisition attempts or timeouts.");

   private static readonly Counter<long> RenewalsCounter = Meter.CreateCounter<long>(
      "beskar.leases.renewals",
      unit: "{operation}",
      description: "Total lease heartbeat or manual renewals.");

   private static readonly Counter<long> TransitionsCounter = Meter.CreateCounter<long>(
      "beskar.leases.mode_transitions",
      unit: "{operation}",
      description: "Total atomic lock upgrades and downgrades.");

   private static readonly Counter<long> ReleasesCounter = Meter.CreateCounter<long>(
      "beskar.leases.releases",
      unit: "{lease}",
      description: "Total clean lease releases.");

   private static readonly Counter<long> LossesCounter = Meter.CreateCounter<long>(
      "beskar.leases.losses",
      unit: "{lease}",
      description: "Total leases lost due to expiration, preemption, or renewal failure.");

   private static readonly Counter<long> StoreErrorsCounter = Meter.CreateCounter<long>(
      "beskar.leases.store_errors",
      unit: "{error}",
      description: "Total backing lease store errors.");

   private static readonly Histogram<double> AcquireWaitMs = Meter.CreateHistogram<double>(
      "beskar.leases.acquire_wait_duration",
      unit: "ms",
      description: "Wait time spent acquiring contended distributed leases.");

   /// <summary>Records a successful lease acquisition.</summary>
   public static void RecordAcquisition(string kind, string mode)
   {
      var tags = new TagList
      {
         { "kind", kind },
         { "mode", mode }
      };

      AcquisitionsCounter.Add(1, tags);
   }

   /// <summary>Records a contended attempt or acquisition timeout.</summary>
   public static void RecordContention(string kind, bool timedOut)
   {
      var tags = new TagList
      {
         { "kind", kind },
         { "reason", timedOut ? "timeout" : "held" }
      };

      ContentionsCounter.Add(1, tags);
   }

   /// <summary>Records a lease renewal result.</summary>
   public static void RecordRenewal(string kind, bool succeeded)
   {
      var tags = new TagList
      {
         { "kind", kind },
         { "result", succeeded ? "ok" : "lost" }
      };

      RenewalsCounter.Add(1, tags);
   }

   /// <summary>Records an atomic lock upgrade or downgrade transition.</summary>
   public static void RecordModeTransition(string kind, bool upgraded)
   {
      var tags = new TagList
      {
         { "kind", kind },
         { "direction", upgraded ? "upgrade" : "downgrade" }
      };

      TransitionsCounter.Add(1, tags);
   }

   /// <summary>Records a clean lease release.</summary>
   public static void RecordRelease(string kind)
   {
      var tags = new TagList { { "kind", kind } };
      ReleasesCounter.Add(1, tags);
   }

   /// <summary>Records an unexpected lease loss.</summary>
   public static void RecordLoss(string kind)
   {
      var tags = new TagList { { "kind", kind } };
      LossesCounter.Add(1, tags);
   }

   /// <summary>Records a store error.</summary>
   public static void RecordStoreError(string code)
   {
      var tags = new TagList { { "code", code } };
      StoreErrorsCounter.Add(1, tags);
   }

   /// <summary>Records wait duration spent waiting for a contended lease.</summary>
   public static void RecordAcquireWait(string kind, double elapsedMs)
   {
      var tags = new TagList { { "kind", kind } };
      AcquireWaitMs.Record(elapsedMs, tags);
   }
}
