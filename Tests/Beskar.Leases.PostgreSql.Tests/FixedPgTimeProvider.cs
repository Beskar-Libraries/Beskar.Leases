namespace Beskar.Leases.PostgreSql.Tests;

internal sealed class FixedPgTimeProvider : TimeProvider
{
   private long _utcTicks;

   public FixedPgTimeProvider(DateTimeOffset initialUtcNow)
   {
      _utcTicks = initialUtcNow.UtcTicks;
   }

   public override DateTimeOffset GetUtcNow()
      => new(Interlocked.Read(ref _utcTicks), TimeSpan.Zero);

   public void Advance(TimeSpan delta)
      => Interlocked.Add(ref _utcTicks, delta.Ticks);
}
