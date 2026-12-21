using Microsoft.Extensions.DependencyInjection;

namespace Beskar.Leases.DependencyInjection;

/// <summary>
/// C# 14 extension methods registering <c>Beskar.Leases</c> services into <see cref="IServiceCollection"/>.
/// </summary>
public static class LeaseServiceCollectionExtensions
{
   extension(IServiceCollection services)
   {
      /// <summary>
      /// Registers <see cref="Contracts.Interfaces.ILeaseManager"/>, <see cref="Contracts.Interfaces.ILeaseStore"/>,
      /// <see cref="Contracts.Interfaces.ILeaseNotificationBus"/>, and <see cref="Fencing.FencingGuard"/>.
      /// </summary>
      public IServiceCollection AddBeskarLeases(Action<LeaseBuilder>? configure = null)
      {
         ArgumentNullException.ThrowIfNull(services);

         var builder = new LeaseBuilder();
         configure?.Invoke(builder);
         builder.RegisterServices(services);
         return services;
      }
   }
}
