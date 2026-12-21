using System.Collections.Concurrent;
using Beskar.Leases.Contracts.Primitives;

namespace Beskar.Leases.Fencing;

/// <summary>
/// Thread-safe, per-resource monotonic fencing-token guard that rejects stale operations
/// originating from paused or partitioned zombie lease holders.
/// </summary>
public sealed class FencingGuard
{
   private readonly ConcurrentDictionary<LeaseResource, ulong> _highWaterMarks = [];

   /// <summary>Gets the number of resources currently tracked by this guard.</summary>
   public int TrackedCount => _highWaterMarks.Count;

   /// <summary>
   /// Validates that <paramref name="token"/> is greater than or equal to the highest token previously accepted
   /// for <paramref name="resource"/> (advancing the high-water mark atomically when strictly greater).
   /// </summary>
   public bool TryAccept(LeaseResource resource, FencingToken token)
   {
      if (!token.IsValid)
      {
         return false;
      }

      while (true)
      {
         if (!_highWaterMarks.TryGetValue(resource, out var current))
         {
            if (_highWaterMarks.TryAdd(resource, token.Value))
            {
               return true;
            }

            continue;
         }

         if (token.Value < current)
         {
            return false;
         }

         if (token.Value == current)
         {
            return true;
         }

         if (_highWaterMarks.TryUpdate(resource, token.Value, current))
         {
            return true;
         }
      }
   }

   /// <summary>
   /// Validates that <paramref name="token"/> is strictly greater than any previously accepted token
   /// for <paramref name="resource"/>, atomically advancing the high-water mark.
   /// </summary>
   public bool TryAdvanceStrict(LeaseResource resource, FencingToken token)
   {
      if (!token.IsValid)
      {
         return false;
      }

      while (true)
      {
         if (!_highWaterMarks.TryGetValue(resource, out var current))
         {
            if (_highWaterMarks.TryAdd(resource, token.Value))
            {
               return true;
            }

            continue;
         }

         if (token.Value <= current)
         {
            return false;
         }

         if (_highWaterMarks.TryUpdate(resource, token.Value, current))
         {
            return true;
         }
      }
   }

   /// <summary>Returns the highest fencing token observed so far for <paramref name="resource"/>.</summary>
   public FencingToken GetHighWaterMark(LeaseResource resource)
      => _highWaterMarks.TryGetValue(resource, out var value) ? new FencingToken(value) : FencingToken.Zero;

   /// <summary>Removes a retired resource watermark from tracking.</summary>
   public bool TryRemove(LeaseResource resource)
      => _highWaterMarks.TryRemove(resource, out _);
}
