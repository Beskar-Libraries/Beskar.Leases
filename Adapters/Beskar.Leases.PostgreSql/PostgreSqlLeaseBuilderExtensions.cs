using Beskar.Leases.DependencyInjection;
using Npgsql;

namespace Beskar.Leases.PostgreSql;

/// <summary>
/// C# 14 builder extensions for swapping PostgreSQL durable stores, session advisory locks,
/// and <c>LISTEN</c>/<c>NOTIFY</c> push wakeups into <see cref="LeaseBuilder"/>.
/// </summary>
public static class PostgreSqlLeaseBuilderExtensions
{
   extension(LeaseBuilder builder)
   {
      /// <summary>Configures durable fencing-token <see cref="PostgreSqlLeaseStore"/> from a connection string.</summary>
      public LeaseBuilder UsePostgreSqlStore(string connectionString, Action<PostgreSqlLeaseStoreOptions>? configure = null)
      {
         ArgumentNullException.ThrowIfNull(builder);
         ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);

         var options = new PostgreSqlLeaseStoreOptions { ConnectionString = connectionString };
         configure?.Invoke(options);

         return builder.UseStore((_, clock) => new PostgreSqlLeaseStore(options, clock), ownsStore: true);
      }

      /// <summary>Configures durable fencing-token <see cref="PostgreSqlLeaseStore"/> from a shared <see cref="NpgsqlDataSource"/>.</summary>
      public LeaseBuilder UsePostgreSqlStore(NpgsqlDataSource dataSource, Action<PostgreSqlLeaseStoreOptions>? configure = null)
      {
         ArgumentNullException.ThrowIfNull(builder);
         ArgumentNullException.ThrowIfNull(dataSource);

         var options = new PostgreSqlLeaseStoreOptions { DataSource = dataSource };
         configure?.Invoke(options);

         return builder.UseStore((_, clock) => new PostgreSqlLeaseStore(options, clock), ownsStore: true);
      }

      /// <summary>Configures native session-bound PostgreSQL advisory locks via <see cref="PostgresAdvisoryLeaseStore"/> from a connection string.</summary>
      public LeaseBuilder UsePostgreSqlAdvisoryLocks(string connectionString)
      {
         ArgumentNullException.ThrowIfNull(builder);
         ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);

         var options = new PostgreSqlLeaseStoreOptions { ConnectionString = connectionString };
         return builder.UseStore((_, clock) => new PostgresAdvisoryLeaseStore(options, clock), ownsStore: true);
      }

      /// <summary>Configures native session-bound PostgreSQL advisory locks via <see cref="PostgresAdvisoryLeaseStore"/> from a shared <see cref="NpgsqlDataSource"/>.</summary>
      public LeaseBuilder UsePostgreSqlAdvisoryLocks(NpgsqlDataSource dataSource)
      {
         ArgumentNullException.ThrowIfNull(builder);
         ArgumentNullException.ThrowIfNull(dataSource);

         var options = new PostgreSqlLeaseStoreOptions { DataSource = dataSource };
         return builder.UseStore((_, clock) => new PostgresAdvisoryLeaseStore(options, clock), ownsStore: true);
      }

      /// <summary>Configures native PostgreSQL <c>LISTEN</c>/<c>NOTIFY</c> push wakeups via <see cref="PostgresListenNotifyBus"/>.</summary>
      public LeaseBuilder UsePostgreSqlListenNotify(string connectionString, string channelName = "beskar_leases_released")
      {
         ArgumentNullException.ThrowIfNull(builder);
         ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);

         return builder.UseNotificationBus((_, clock) => new PostgresListenNotifyBus(connectionString, channelName, clock), ownsBus: true);
      }

      /// <summary>Configures native PostgreSQL <c>LISTEN</c>/<c>NOTIFY</c> push wakeups from a shared <see cref="NpgsqlDataSource"/>.</summary>
      public LeaseBuilder UsePostgreSqlListenNotify(NpgsqlDataSource dataSource, string channelName = "beskar_leases_released")
      {
         ArgumentNullException.ThrowIfNull(builder);
         ArgumentNullException.ThrowIfNull(dataSource);

         return builder.UseNotificationBus((_, clock) => new PostgresListenNotifyBus(dataSource, channelName, clock), ownsBus: true);
      }
   }
}
