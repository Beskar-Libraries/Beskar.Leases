using Beskar.Leases.DependencyInjection;

namespace Beskar.Leases.SqlServer;

/// <summary>
/// C# 14 builder extensions for swapping SQL Server durable or <c>sp_getapplock</c> lease stores into <see cref="LeaseBuilder"/>.
/// </summary>
public static class SqlServerLeaseBuilderExtensions
{
   extension(LeaseBuilder builder)
   {
      /// <summary>Configures durable fencing-token <see cref="SqlServerLeaseStore"/>.</summary>
      public LeaseBuilder UseSqlServerStore(string connectionString, Action<SqlServerLeaseStoreOptions>? configure = null)
      {
         ArgumentNullException.ThrowIfNull(builder);
         ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);

         var options = new SqlServerLeaseStoreOptions { ConnectionString = connectionString };
         configure?.Invoke(options);

         return builder.UseStore((_, clock) => new SqlServerLeaseStore(options, clock), ownsStore: true);
      }

      /// <summary>Configures native session-scoped SQL Server <c>sp_getapplock</c> locking via <see cref="SqlServerAppLockLeaseStore"/>.</summary>
      public LeaseBuilder UseSqlServerAppLocks(string connectionString)
      {
         ArgumentNullException.ThrowIfNull(builder);
         ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);

         return builder.UseStore((_, clock) => new SqlServerAppLockLeaseStore(connectionString, clock), ownsStore: true);
      }
   }
}
