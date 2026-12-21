namespace Beskar.Leases.Tests.Support;

internal sealed class FakeTimer : ITimer
{
   private readonly FakeTimeProvider _provider;
   private readonly TimerCallback _callback;
   private readonly object? _state;
   private long _dueUtcTicks;
   private long _periodTicks;
   private int _disposed;

   public FakeTimer(FakeTimeProvider provider, TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
   {
      _provider = provider;
      _callback = callback;
      _state = state;
      ApplySchedule(dueTime, period);
   }

   public bool Change(TimeSpan dueTime, TimeSpan period)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return false;
      }

      ApplySchedule(dueTime, period);
      _provider.FireDueTimers();
      return true;
   }

   public bool TryFire(long nowUtcTicks)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return false;
      }

      var due = Interlocked.Read(ref _dueUtcTicks);

      if (due == long.MaxValue || nowUtcTicks < due)
      {
         return false;
      }

      var period = Interlocked.Read(ref _periodTicks);
      var nextDue = period > 0 ? AddSaturating(nowUtcTicks, period) : long.MaxValue;

      if (Interlocked.CompareExchange(ref _dueUtcTicks, nextDue, due) != due)
      {
         return false;
      }

      _callback(_state);
      return true;
   }

   public void Dispose()
   {
      if (Interlocked.Exchange(ref _disposed, 1) == 0)
      {
         Interlocked.Exchange(ref _dueUtcTicks, long.MaxValue);
         _provider.RemoveTimer(this);
      }
   }

   public ValueTask DisposeAsync()
   {
      Dispose();
      return ValueTask.CompletedTask;
   }

   private void ApplySchedule(TimeSpan dueTime, TimeSpan period)
   {
      var periodTicks = period == Timeout.InfiniteTimeSpan || period <= TimeSpan.Zero ? 0L : period.Ticks;
      Interlocked.Exchange(ref _periodTicks, periodTicks);

      if (dueTime == Timeout.InfiniteTimeSpan)
      {
         Interlocked.Exchange(ref _dueUtcTicks, long.MaxValue);
         return;
      }

      var now = _provider.GetUtcNow().UtcTicks;
      var due = dueTime <= TimeSpan.Zero ? now : AddSaturating(now, dueTime.Ticks);
      Interlocked.Exchange(ref _dueUtcTicks, due);
   }

   private static long AddSaturating(long baseTicks, long deltaTicks)
      => deltaTicks >= long.MaxValue - baseTicks ? long.MaxValue : baseTicks + deltaTicks;
}
