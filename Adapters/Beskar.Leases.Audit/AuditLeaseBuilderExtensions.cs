using Beskar.Audit.Contracts.Interfaces;
using Beskar.Leases.Contracts.Interfaces;
using Beskar.Leases.DependencyInjection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Beskar.Leases.Audit;

/// <summary>
/// Fluent builder and dependency injection extensions wiring <c>Beskar.Leases</c> lifecycle auditing
/// into <c>Beskar.Audit</c>.
/// </summary>
public static class AuditLeaseBuilderExtensions
{
   extension(LeaseBuilder builder)
   {
      /// <summary>
      /// Registers an <see cref="AuditLeaseObserver"/> resolving <see cref="IAuditRecorder"/> from
      /// dependency injection when used with <see cref="LeaseServiceCollectionExtensions.AddBeskarLeases"/>.
      /// </summary>
      public LeaseBuilder UseBeskarAudit(Action<LeaseAuditOptions>? configure = null)
      {
         ArgumentNullException.ThrowIfNull(builder);

         var options = new LeaseAuditOptions();
         configure?.Invoke(options);
         options.Validate();
         var snapshot = options.Clone();

         return builder.AddObserver(sp =>
         {
            if (sp is null)
            {
               throw new InvalidOperationException(
                  "UseBeskarAudit() without an explicit IAuditRecorder requires dependency injection. "
                  + "Pass an IAuditRecorder instance to UseBeskarAudit(IAuditRecorder, ...) when using LeaseManager.CreateBuilder().");
            }

            return new AuditLeaseObserver(sp.GetRequiredService<IAuditRecorder>(), snapshot);
         });
      }

      /// <summary>
      /// Registers an owned <see cref="AuditLeaseObserver"/> writing directly to the supplied <paramref name="auditRecorder"/>.
      /// </summary>
      public LeaseBuilder UseBeskarAudit(
         IAuditRecorder auditRecorder,
         Action<LeaseAuditOptions>? configure = null)
      {
         ArgumentNullException.ThrowIfNull(builder);
         ArgumentNullException.ThrowIfNull(auditRecorder);

         var options = new LeaseAuditOptions();
         configure?.Invoke(options);
         options.Validate();

         return builder.AddObserver(new AuditLeaseObserver(auditRecorder, options), ownsObserver: true);
      }

      /// <summary>
      /// Registers a caller-managed <see cref="AuditLeaseObserver"/> instance so the caller retains direct
      /// access to <see cref="AuditLeaseObserver.FlushAsync"/>, counters, and disposal.
      /// </summary>
      public LeaseBuilder UseBeskarAudit(AuditLeaseObserver observer)
      {
         ArgumentNullException.ThrowIfNull(builder);
         ArgumentNullException.ThrowIfNull(observer);

         return builder.AddObserver(observer, ownsObserver: false);
      }
   }

   extension(IServiceCollection services)
   {
      /// <summary>
      /// Registers <see cref="AuditLeaseObserver"/> as a singleton and exposes it as an <see cref="ILeaseObserver"/>
      /// so consumers can inject <see cref="AuditLeaseObserver"/> directly for flushing or metrics alongside <see cref="ILeaseManager"/>.
      /// </summary>
      public IServiceCollection AddBeskarLeasesAudit(Action<LeaseAuditOptions>? configure = null)
      {
         ArgumentNullException.ThrowIfNull(services);

         var options = new LeaseAuditOptions();
         configure?.Invoke(options);
         options.Validate();
         var snapshot = options.Clone();

         services.Replace(ServiceDescriptor.Singleton(snapshot));
         services.Replace(ServiceDescriptor.Singleton(sp => new AuditLeaseObserver(
            sp.GetRequiredService<IAuditRecorder>(),
            snapshot)));
         services.TryAddEnumerable(ServiceDescriptor.Singleton<ILeaseObserver, AuditLeaseObserver>(
            sp => sp.GetRequiredService<AuditLeaseObserver>()));

         return services;
      }
   }
}
