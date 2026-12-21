using Beskar.Leases.DependencyInjection;

namespace Beskar.Leases.Sqlite;

/// <summary>
/// C# 14 builder extensions for swapping <see cref="SqliteLeaseStore"/> into <see cref="LeaseBuilder"/>.
/// </summary>
public static class SqliteLeaseBuilderExtensions
{
   extension(LeaseBuilder builder)
   {
      /// <summary>Configures <see cref="SqliteLeaseStore"/> from a SQLite connection string.</summary>
      public LeaseBuilder UseSqliteStore(string connectionString, Action<SqliteLeaseStoreOptions>? configure = null)
      {
         ArgumentNullException.ThrowIfNull(builder);
         ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);

         var options = new SqliteLeaseStoreOptions { ConnectionString = connectionString };
         configure?.Invoke(options);

         return builder.UseStore((_, clock) => new SqliteLeaseStore(options, clock), ownsStore: true);
      }

      /// <summary>Configures <see cref="SqliteLeaseStore"/> backed by a local WAL-mode SQLite file.</summary>
      public LeaseBuilder UseSqliteFile(string filePath, Action<SqliteLeaseStoreOptions>? configure = null)
      {
         ArgumentNullException.ThrowIfNull(builder);

         var options = SqliteLeaseStoreOptions.ForFile(filePath);
         configure?.Invoke(options);

         return builder.UseStore((_, clock) => new SqliteLeaseStore(options, clock), ownsStore: true);
      }

      /// <summary>Configures <see cref="SqliteLeaseStore"/> backed by an isolated in-memory SQLite database.</summary>
      public LeaseBuilder UseSqliteInMemory(Action<SqliteLeaseStoreOptions>? configure = null)
      {
         ArgumentNullException.ThrowIfNull(builder);

         var options = SqliteLeaseStoreOptions.ForInMemory();
         configure?.Invoke(options);

         return builder.UseStore((_, clock) => new SqliteLeaseStore(options, clock), ownsStore: true);
      }
   }
}
