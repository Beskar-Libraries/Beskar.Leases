using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Memory.Results;

namespace Beskar.Leases.Execution;

/// <summary>
/// Ergonomic C# 14 extension methods on <see cref="LeaseDescriptor"/> powering both direct descriptors
/// and source-generated <c>[LeaseCatalog]</c> members.
/// </summary>
public static class LeaseDescriptorExtensions
{
   extension(LeaseDescriptor descriptor)
   {
      /// <summary>Acquires the lease using the descriptor's default mode, concurrency, TTL, and wait timeout.</summary>
      public ValueTask<Result<ILeaseHandle, LeaseError>> AcquireAsync(
         ILeaseManager manager,
         LeaseAcquireOptions options = default,
         CancellationToken ct = default)
      {
         ArgumentNullException.ThrowIfNull(manager);

         var merged = MergeOptions(descriptor, options);
         return manager.AcquireAsync(descriptor.Resource, descriptor.DefaultMode, descriptor.MaxConcurrency, merged, ct);
      }

      /// <summary>Attempts to acquire the lease immediately without waiting.</summary>
      public ValueTask<Result<ILeaseHandle, LeaseError>> TryAcquireAsync(
         ILeaseManager manager,
         LeaseAcquireOptions options = default,
         CancellationToken ct = default)
      {
         ArgumentNullException.ThrowIfNull(manager);

         var merged = MergeOptions(descriptor, options);
         return manager.TryAcquireAsync(descriptor.Resource, descriptor.DefaultMode, descriptor.MaxConcurrency, merged, ct);
      }

      /// <summary>Acquires a shared reader lease on this resource (blocking exclusive writers).</summary>
      public ValueTask<Result<ILeaseHandle, LeaseError>> AcquireReadAsync(
         ILeaseManager manager,
         LeaseAcquireOptions options = default,
         CancellationToken ct = default)
      {
         ArgumentNullException.ThrowIfNull(manager);

         var merged = MergeOptions(descriptor, options);
         return manager.AcquireAsync(descriptor.Resource, LeaseMode.Read, 1, merged, ct);
      }

      /// <summary>Acquires an exclusive writer lease on this resource (blocking readers and other writers).</summary>
      public ValueTask<Result<ILeaseHandle, LeaseError>> AcquireWriteAsync(
         ILeaseManager manager,
         LeaseAcquireOptions options = default,
         CancellationToken ct = default)
      {
         ArgumentNullException.ThrowIfNull(manager);

         var merged = MergeOptions(descriptor, options);
         return manager.AcquireAsync(descriptor.Resource, LeaseMode.Exclusive, 1, merged, ct);
      }

      /// <summary>Acquires a counting semaphore permit using this descriptor's <see cref="LeaseDescriptor.MaxConcurrency"/>.</summary>
      public ValueTask<Result<ILeaseHandle, LeaseError>> AcquirePermitAsync(
         ILeaseManager manager,
         LeaseAcquireOptions options = default,
         CancellationToken ct = default)
      {
         ArgumentNullException.ThrowIfNull(manager);

         var merged = MergeOptions(descriptor, options);
         return manager.AcquireAsync(descriptor.Resource, LeaseMode.Semaphore, descriptor.MaxConcurrency, merged, ct);
      }

      /// <summary>
      /// Acquires the lease, invokes <paramref name="work"/> with a <see cref="CancellationToken"/> linked to
      /// <see cref="ILeaseHandle.LostToken"/>, and deterministically releases the lease on completion or exception.
      /// </summary>
      public async ValueTask<Result<TResult, LeaseError>> RunAsync<TResult>(
         ILeaseManager manager,
         Func<ILeaseHandle, CancellationToken, ValueTask<TResult>> work,
         LeaseAcquireOptions options = default,
         CancellationToken ct = default)
      {
         ArgumentNullException.ThrowIfNull(manager);
         ArgumentNullException.ThrowIfNull(work);

         var acquire = await descriptor.AcquireAsync(manager, options, ct).ConfigureAwait(false);

         if (acquire.Failed)
         {
            return new(acquire.Error);
         }

         await using var lease = acquire.Success;
         using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(ct, lease.LostToken);
         var result = await work(lease, linkedCts.Token).ConfigureAwait(false);
         return new(result);
      }

      /// <summary>
      /// Acquires the lease, executes a void asynchronous critical section linked to <see cref="ILeaseHandle.LostToken"/>,
      /// and deterministically releases the lease.
      /// </summary>
      public async ValueTask<VoidResult<LeaseError>> RunAsync(
         ILeaseManager manager,
         Func<ILeaseHandle, CancellationToken, ValueTask> work,
         LeaseAcquireOptions options = default,
         CancellationToken ct = default)
      {
         ArgumentNullException.ThrowIfNull(manager);
         ArgumentNullException.ThrowIfNull(work);

         var acquire = await descriptor.AcquireAsync(manager, options, ct).ConfigureAwait(false);

         if (acquire.Failed)
         {
            return new(acquire.Error);
         }

         await using var lease = acquire.Success;
         using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(ct, lease.LostToken);
         await work(lease, linkedCts.Token).ConfigureAwait(false);
         return new();
      }
   }

   private static LeaseAcquireOptions MergeOptions(LeaseDescriptor descriptor, LeaseAcquireOptions callOptions)
      => new(
         callOptions.Ttl ?? descriptor.DefaultTtl,
         callOptions.AcquireTimeout ?? descriptor.DefaultAcquireTimeout,
         callOptions.AutoRenew,
         callOptions.Metadata,
         callOptions.AllowReentry);
}
