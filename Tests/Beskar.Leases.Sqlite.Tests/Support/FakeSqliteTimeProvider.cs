namespace Beskar.Leases.Sqlite.Tests.Support;

internal sealed class FakeSqliteTimeProvider : TimeProvider
{
   private long _utcTicks;

   public FakeSqliteTimeProvider(DateTimeOffset initialUtcNow)
   {
      _utcTicks = initialUtcNow.UtcTicks;
   }

   public override DateTimeOffset GetUtcNow()
      => new(Interlocked.Read(ref _utcTicks), TimeSpan.Zero);

   public void Advance(TimeSpan delta)
      => Interlocked.Add(ref _utcTicks, delta.Ticks);
}
