namespace Beskar.Leases.Tests.Support;

internal sealed class FakeTimeProvider : TimeProvider
{
   private long _utcTicks;

   public FakeTimeProvider(DateTimeOffset initialUtcNow)
   {
      _utcTicks = initialUtcNow.UtcTicks;
   }

   public override DateTimeOffset GetUtcNow()
      => new(Interlocked.Read(ref _utcTicks), TimeSpan.Zero);

   public void Advance(TimeSpan delta)
      => Interlocked.Add(ref _utcTicks, delta.Ticks);

   public void SetUtcNow(DateTimeOffset utcNow)
      => Interlocked.Exchange(ref _utcTicks, utcNow.UtcTicks);
}
