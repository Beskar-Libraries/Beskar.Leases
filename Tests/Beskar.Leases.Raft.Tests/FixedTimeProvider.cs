namespace Beskar.Leases.Raft.Tests;

internal sealed class FixedTimeProvider(DateTimeOffset utcNow) : TimeProvider
{
   private DateTimeOffset _utcNow = utcNow;

   public override DateTimeOffset GetUtcNow() => _utcNow;

   public void Advance(TimeSpan delta) => _utcNow = _utcNow.Add(delta);
}
