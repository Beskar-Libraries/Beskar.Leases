using Npgsql;

namespace Beskar.Leases.PostgreSql;

/// <summary>
/// Configuration options for <see cref="PostgreSqlLeaseStore"/> and <see cref="PostgresAdvisoryLeaseStore"/>.
/// </summary>
public sealed class PostgreSqlLeaseStoreOptions
{
   /// <summary>Gets or sets the PostgreSQL connection string used when <see cref="DataSource"/> is not provided.</summary>
   public string? ConnectionString { get; set; }

   /// <summary>Gets or sets an externally managed <see cref="NpgsqlDataSource"/>.</summary>
   public NpgsqlDataSource? DataSource { get; set; }

   /// <summary>Gets or sets the PostgreSQL schema name. Defaults to <c>public</c>.</summary>
   public string SchemaName { get; set; } = "public";

   /// <summary>Gets or sets the table prefix for lease tables. Defaults to <c>beskar_leases</c>.</summary>
   public string TablePrefix { get; set; } = "beskar_leases";

   /// <summary>
   /// Gets or sets a value indicating whether to create the active-holders table as <c>UNLOGGED</c>
   /// (skips WAL fsync on ephemeral holder churn). The fencing-watermark table is always created durable.
   /// </summary>
   public bool UseUnloggedTables { get; set; }

   /// <summary>Gets or sets a value indicating whether schema DDL executes automatically on first use.</summary>
   public bool AutoCreateSchema { get; set; } = true;

   /// <summary>
   /// Gets or sets a value indicating whether lease timestamps are computed from the client <see cref="TimeProvider"/>
   /// instead of PostgreSQL's authoritative <c>clock_timestamp()</c>. Defaults to <c>false</c>.
   /// Enable only for single-process deterministic tests using a fake <see cref="TimeProvider"/>.
   /// </summary>
   public bool UseClientClock { get; set; }

   internal PostgreSqlLeaseStoreOptions Clone()
      => new()
      {
         ConnectionString = ConnectionString,
         DataSource = DataSource,
         SchemaName = SchemaName,
         TablePrefix = TablePrefix,
         UseUnloggedTables = UseUnloggedTables,
         AutoCreateSchema = AutoCreateSchema,
         UseClientClock = UseClientClock
      };
}
