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

   /// <summary>Gets or sets a value indicating whether to create <c>UNLOGGED</c> tables (skips WAL fsync for ultra-fast ephemeral leases).</summary>
   public bool UseUnloggedTables { get; set; }

   /// <summary>Gets or sets a value indicating whether schema DDL executes automatically on first use.</summary>
   public bool AutoCreateSchema { get; set; } = true;
}
