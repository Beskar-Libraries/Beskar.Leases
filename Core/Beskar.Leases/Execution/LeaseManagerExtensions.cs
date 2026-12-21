using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Memory.Results;

namespace Beskar.Leases.Execution;

/// <summary>
/// Ergonomic C# 14 extension methods on <see cref="ILeaseManager"/> for global, entity, database table,
/// semaphore, re-entrant, scoped critical-section, barrier, and leader-election operations.
/// </summary>
public static class LeaseManagerExtensions
{
   extension(ILeaseManager manager)
   {
      /// <summary>Acquires a cluster-wide global exclusive lease.</summary>
      public ValueTask<Result<ILeaseHandle, LeaseError>> AcquireGlobalAsync(
         string name,
         LeaseAcquireOptions options = default,
         CancellationToken ct = default)
      {
         ArgumentNullException.ThrowIfNull(manager);
         return manager.AcquireAsync(LeaseResource.Global(name), LeaseMode.Exclusive, 1, options, ct);
      }

      /// <summary>Acquires an exclusive lease scoped to an entity type and identifier.</summary>
      public ValueTask<Result<ILeaseHandle, LeaseError>> AcquireEntityAsync(
         string entityType,
         string entityId,
         LeaseAcquireOptions options = default,
         CancellationToken ct = default)
      {
         ArgumentNullException.ThrowIfNull(manager);
         return manager.AcquireAsync(LeaseResource.Entity(entityType, entityId), LeaseMode.Exclusive, 1, options, ct);
      }

      /// <summary>Acquires a shared reader lease on a database schema/table.</summary>
      public ValueTask<Result<ILeaseHandle, LeaseError>> AcquireTableReadAsync(
         string schema,
         string tableName,
         LeaseAcquireOptions options = default,
         CancellationToken ct = default)
      {
         ArgumentNullException.ThrowIfNull(manager);
         return manager.AcquireAsync(LeaseResource.Table(schema, tableName), LeaseMode.Read, 1, options, ct);
      }

      /// <summary>Acquires an exclusive writer lease on a database schema/table.</summary>
      public ValueTask<Result<ILeaseHandle, LeaseError>> AcquireTableWriteAsync(
         string schema,
         string tableName,
         LeaseAcquireOptions options = default,
         CancellationToken ct = default)
      {
         ArgumentNullException.ThrowIfNull(manager);
         return manager.AcquireAsync(LeaseResource.Table(schema, tableName), LeaseMode.Exclusive, 1, options, ct);
      }

      /// <summary>Acquires a cluster-wide counting semaphore permit capped at <paramref name="maxConcurrency"/>.</summary>
      public ValueTask<Result<ILeaseHandle, LeaseError>> AcquireSemaphoreAsync(
         LeaseResource resource,
         int maxConcurrency,
         LeaseAcquireOptions options = default,
         CancellationToken ct = default)
      {
         ArgumentNullException.ThrowIfNull(manager);
         return manager.AcquireAsync(resource, LeaseMode.Semaphore, maxConcurrency, options, ct);
      }

      /// <summary>Acquires a re-entrant lease scoped to the current async execution flow without self-deadlocking nested calls.</summary>
      public ValueTask<Result<ILeaseHandle, LeaseError>> AcquireReentrantAsync(
         LeaseResource resource,
         LeaseMode mode = LeaseMode.Exclusive,
         LeaseAcquireOptions options = default,
         CancellationToken ct = default)
      {
         ArgumentNullException.ThrowIfNull(manager);
         return manager.AcquireAsync(resource, mode, 1, options with { AllowReentry = true }, ct);
      }

      /// <summary>Executes <paramref name="work"/> while holding an exclusive lease on <paramref name="resource"/>.</summary>
      public ValueTask<Result<TResult, LeaseError>> RunExclusiveAsync<TResult>(
         LeaseResource resource,
         Func<ILeaseHandle, CancellationToken, ValueTask<TResult>> work,
         LeaseAcquireOptions options = default,
         CancellationToken ct = default)
      {
         ArgumentNullException.ThrowIfNull(manager);
         return new LeaseDescriptor(resource, LeaseMode.Exclusive).RunAsync(manager, work, options, ct);
      }

      /// <summary>Creates a <see cref="LeaderElectionRunner"/> competing on <paramref name="resource"/>.</summary>
      public ILeaderElection CreateLeaderElection(
         LeaseResource resource,
         LeaderElectionOptions? options = null)
      {
         ArgumentNullException.ThrowIfNull(manager);
         return new LeaderElectionRunner(manager, resource, options);
      }

      /// <summary>Creates a cluster-wide <see cref="DistributedBarrier"/> synchronizing <paramref name="participantCount"/> nodes.</summary>
      public IDistributedBarrier CreateBarrier(
         string barrierName,
         int participantCount,
         TimeSpan? pollInterval = null)
      {
         ArgumentNullException.ThrowIfNull(manager);
         return new DistributedBarrier(manager, barrierName, participantCount, pollInterval);
      }
   }
}
