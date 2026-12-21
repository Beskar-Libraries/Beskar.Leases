namespace Beskar.Leases.Tests.Support;

internal sealed class FakeTimeProvider : TimeProvider
{
   private readonly Lock _gate = new();
   private readonly List<FakeTimer> _timers = [];
   private long _utcTicks;

   public FakeTimeProvider(DateTimeOffset initialUtcNow)
   {
      _utcTicks = initialUtcNow.UtcTicks;
   }

   public override DateTimeOffset GetUtcNow()
      => new(Interlocked.Read(ref _utcTicks), TimeSpan.Zero);

   public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
   {
      var timer = new FakeTimer(this, callback, state, dueTime, period);

      lock (_gate)
      {
         _timers.Add(timer);
      }

      FireDueTimers();
      return timer;
   }

   public void Advance(TimeSpan delta)
   {
      Interlocked.Add(ref _utcTicks, delta.Ticks);
      FireDueTimers();
   }

   public void SetUtcNow(DateTimeOffset utcNow)
   {
      Interlocked.Exchange(ref _utcTicks, utcNow.UtcTicks);
      FireDueTimers();
   }

   internal void RemoveTimer(FakeTimer timer)
   {
      lock (_gate)
      {
         _timers.Remove(timer);
      }
   }

   internal void FireDueTimers()
   {
      while (true)
      {
         FakeTimer[] snapshot;

         lock (_gate)
         {
            if (_timers.Count == 0)
            {
               return;
            }

            snapshot = [.. _timers];
         }

         var now = Interlocked.Read(ref _utcTicks);
         var firedAny = false;

         for (var i = 0; i < snapshot.Length; i++)
         {
            if (snapshot[i].TryFire(now))
            {
               firedAny = true;
            }
         }

         if (!firedAny)
         {
            return;
         }
      }
   }
}
