namespace Beskar.Leases.Raft.Tests;

internal sealed class AdvanceableTimeProvider : TimeProvider
{
   private long _utcTicks;

   public AdvanceableTimeProvider(DateTimeOffset initialUtcNow)
   {
      _utcTicks = initialUtcNow.UtcTicks;
   }

   public override DateTimeOffset GetUtcNow()
      => new(Interlocked.Read(ref _utcTicks), TimeSpan.Zero);

   public void Advance(TimeSpan delta)
      => Interlocked.Add(ref _utcTicks, delta.Ticks);
}
