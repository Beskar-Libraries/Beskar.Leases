using Beskar.Leases.Contracts.Interfaces;

namespace Beskar.Leases.Execution;

internal sealed class MultiLeaseHandle : IMultiLeaseHandle
{
   private static readonly CancellationToken CanceledToken = new(canceled: true);

   private readonly ILeaseHandle[] _leases;
   private readonly Lock _lostGate = new();
   private CancellationTokenSource? _linkedLostCts;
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

   public CancellationToken LostToken
   {
      get
      {
         lock (_lostGate)
         {
            if (Volatile.Read(ref _disposed) != 0 || _linkedLostCts is null)
            {
               return CanceledToken;
            }

            return _linkedLostCts.Token;
         }
      }
   }

   public bool IsLost
   {
      get
      {
         if (Volatile.Read(ref _disposed) != 0)
         {
            return true;
         }

         lock (_lostGate)
         {
            if (_linkedLostCts is null || _linkedLostCts.IsCancellationRequested)
            {
               return true;
            }
         }

         for (var i = 0; i < _leases.Length; i++)
         {
            if (_leases[i].IsLost)
            {
               return true;
            }
         }

         return false;
      }
   }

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

      CancellationTokenSource? cts;

      lock (_lostGate)
      {
         cts = _linkedLostCts;
         _linkedLostCts = null;
      }

      cts?.Dispose();
   }
}
