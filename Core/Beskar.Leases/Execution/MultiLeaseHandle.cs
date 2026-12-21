using Beskar.Leases.Contracts.Interfaces;

namespace Beskar.Leases.Execution;

internal sealed class MultiLeaseHandle : IMultiLeaseHandle
{
   private readonly ILeaseHandle[] _leases;
   private readonly CancellationTokenSource _linkedLostCts;
   private int _disposed;

   public MultiLeaseHandle(ILeaseHandle[] leases)
   {
      _leases = leases;

      var tokens = new CancellationToken[leases.Length];

      for (var i = 0; i < leases.Length; i++)
      {
         tokens[i] = leases[i].LostToken;
      }

      _linkedLostCts = CancellationTokenSource.CreateLinkedTokenSource(tokens);
   }

   public IReadOnlyList<ILeaseHandle> Leases => _leases;

   public CancellationToken LostToken => _linkedLostCts.Token;

   public bool IsLost => Volatile.Read(ref _disposed) != 0 || _linkedLostCts.IsCancellationRequested;

   public async ValueTask DisposeAsync()
   {
      if (Interlocked.Exchange(ref _disposed, 1) != 0)
      {
         return;
      }

      for (var i = _leases.Length - 1; i >= 0; i--)
      {
         try
         {
            await _leases[i].DisposeAsync().ConfigureAwait(false);
         }
         catch
         {
            // ignored
         }
      }

      _linkedLostCts.Dispose();
   }
}
