using Microsoft.Data.Sqlite;

namespace Beskar.Leases.Sqlite;

/// <summary>
/// Configuration options for <see cref="SqliteLeaseStore"/>.
/// </summary>
public sealed class SqliteLeaseStoreOptions
{
   /// <summary>Gets or sets the SQLite connection string. Defaults to an in-memory database.</summary>
   public string ConnectionString { get; set; } = "Data Source=:memory:";

   /// <summary>Gets or sets the table prefix used for lease tables. Defaults to <c>beskar_leases</c>.</summary>
   public string TablePrefix { get; set; } = "beskar_leases";

   /// <summary>Gets or sets a value indicating whether WAL journal mode is enabled on disk-backed databases.</summary>
   public bool EnableWalMode { get; set; } = true;

   /// <summary>Gets or sets a value indicating whether WAL mode uses <c>PRAGMA synchronous = FULL</c> for power-loss durability. Defaults to <c>true</c>.</summary>
   public bool FullSynchronousWal { get; set; } = true;

   /// <summary>Gets or sets the SQLite busy timeout in milliseconds. Defaults to 5000 ms.</summary>
   public int BusyTimeoutMilliseconds { get; set; } = 5000;

   /// <summary>Gets or sets a value indicating whether the schema is created automatically on first use.</summary>
   public bool AutoCreateSchema { get; set; } = true;

   /// <summary>Creates options targeting a local WAL-mode SQLite database file.</summary>
   public static SqliteLeaseStoreOptions ForFile(string filePath, string tablePrefix = "beskar_leases")
   {
      ArgumentException.ThrowIfNullOrWhiteSpace(filePath);

      var builder = new SqliteConnectionStringBuilder
      {
         DataSource = filePath,
         Mode = SqliteOpenMode.ReadWriteCreate,
         Pooling = false
      };

      return new SqliteLeaseStoreOptions
      {
         ConnectionString = builder.ToString(),
         TablePrefix = tablePrefix,
         EnableWalMode = true
      };
   }

   /// <summary>Creates options targeting an isolated in-memory SQLite database.</summary>
   public static SqliteLeaseStoreOptions ForInMemory(string tablePrefix = "beskar_leases")
      => new()
      {
         ConnectionString = "Data Source=:memory:",
         TablePrefix = tablePrefix,
         EnableWalMode = false
      };

   internal SqliteLeaseStoreOptions Clone()
      => new()
      {
         ConnectionString = ConnectionString,
         TablePrefix = TablePrefix,
         EnableWalMode = EnableWalMode,
         FullSynchronousWal = FullSynchronousWal,
         BusyTimeoutMilliseconds = BusyTimeoutMilliseconds,
         AutoCreateSchema = AutoCreateSchema
      };
}
