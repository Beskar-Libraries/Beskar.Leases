using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Memory.Results;

namespace Beskar.Leases.Execution;

internal sealed class ReentrantLeaseHandle : ILeaseHandle
{
   private readonly ReentrantLeaseEntry _entry;
   private int _disposed;

   public ReentrantLeaseHandle(ReentrantLeaseEntry entry)
   {
      _entry = entry;
   }

   public LeaseResource Resource => _entry.RootHandle.Resource;

   public LeaseMode Mode => _entry.RootHandle.Mode;

   public string OwnerId => _entry.RootHandle.OwnerId;

   public string LeaseId => _entry.RootHandle.LeaseId;

   public FencingToken FencingToken => _entry.RootHandle.FencingToken;

   public DateTimeOffset AcquiredAtUtc => _entry.RootHandle.AcquiredAtUtc;

   public DateTimeOffset ExpiresAtUtc => _entry.RootHandle.ExpiresAtUtc;

   public CancellationToken LostToken => _entry.RootHandle.LostToken;

   public bool IsLost => Volatile.Read(ref _disposed) != 0 || _entry.RootHandle.IsLost;

   public TimeSpan RemainingTime => Volatile.Read(ref _disposed) != 0 ? TimeSpan.Zero : _entry.RootHandle.RemainingTime;

   public bool IsExpiringSoon(TimeSpan margin) => Volatile.Read(ref _disposed) != 0 || _entry.RootHandle.IsExpiringSoon(margin);

   public ValueTask<VoidResult<LeaseError>> RenewAsync(TimeSpan? extension = null, CancellationToken ct = default)
      => Volatile.Read(ref _disposed) != 0
         ? ValueTask.FromResult<VoidResult<LeaseError>>(new(LeaseError.LeaseLost(Resource)))
         : _entry.RootHandle.RenewAsync(extension, ct);

   public ValueTask<Result<FencingToken, LeaseError>> UpgradeToWriteAsync(TimeSpan? ttl = null, CancellationToken ct = default)
      => Volatile.Read(ref _disposed) != 0
         ? ValueTask.FromResult<Result<FencingToken, LeaseError>>(new(LeaseError.LeaseLost(Resource)))
         : _entry.RootHandle.UpgradeToWriteAsync(ttl, ct);

   public ValueTask<Result<FencingToken, LeaseError>> DowngradeToReadAsync(TimeSpan? ttl = null, CancellationToken ct = default)
   {
      if (Volatile.Read(ref _disposed) != 0)
      {
         return ValueTask.FromResult<Result<FencingToken, LeaseError>>(new(LeaseError.LeaseLost(Resource)));
      }

      if (Volatile.Read(ref _entry.ReferenceCount) > 1)
      {
         return ValueTask.FromResult<Result<FencingToken, LeaseError>>(
            new(LeaseError.InvalidModeTransition("Cannot downgrade a re-entrant exclusive lease while nested scopes are still active.")));
      }

      return _entry.RootHandle.DowngradeToReadAsync(ttl, ct);
   }

   public async ValueTask<VoidResult<LeaseError>> ReleaseAsync(CancellationToken ct = default)
   {
      if (Interlocked.Exchange(ref _disposed, 1) != 0)
      {
         return new();
      }

      var remaining = Interlocked.Decrement(ref _entry.ReferenceCount);

      if (remaining == 0)
      {
         _entry.Detach();

         try
         {
            return await _entry.RootHandle.ReleaseAsync(ct).ConfigureAwait(false);
         }
         finally
         {
            await _entry.RootHandle.DisposeAsync().ConfigureAwait(false);
         }
      }

      return new();
   }

   public async ValueTask DisposeAsync()
   {
      if (Interlocked.Exchange(ref _disposed, 1) != 0)
      {
         return;
      }

      var remaining = Interlocked.Decrement(ref _entry.ReferenceCount);

      if (remaining == 0)
      {
         _entry.Detach();
         await _entry.RootHandle.DisposeAsync().ConfigureAwait(false);
      }
   }
}
