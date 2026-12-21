namespace Beskar.Leases.SqlServer;

/// <summary>
/// Configuration options for <see cref="SqlServerLeaseStore"/> and <see cref="SqlServerAppLockLeaseStore"/>.
/// </summary>
public sealed class SqlServerLeaseStoreOptions
{
   /// <summary>Gets or sets the SQL Server connection string.</summary>
   public string? ConnectionString { get; set; }

   /// <summary>Gets or sets the SQL Server schema name. Defaults to <c>dbo</c>.</summary>
   public string SchemaName { get; set; } = "dbo";

   /// <summary>Gets or sets the table prefix. Defaults to <c>BeskarLeases</c>.</summary>
   public string TablePrefix { get; set; } = "BeskarLeases";

   /// <summary>Gets or sets a value indicating whether schema DDL executes automatically on first use.</summary>
   public bool AutoCreateSchema { get; set; } = true;

   /// <summary>
   /// Gets or sets a value indicating whether lease timestamps are computed from the client <see cref="TimeProvider"/>
   /// instead of SQL Server's authoritative <c>SYSUTCDATETIME()</c>. Defaults to <c>false</c>.
   /// Enable only for single-process deterministic tests using a fake <see cref="TimeProvider"/>.
   /// </summary>
   public bool UseClientClock { get; set; }

   internal SqlServerLeaseStoreOptions Clone()
      => new()
      {
         ConnectionString = ConnectionString,
         SchemaName = SchemaName,
         TablePrefix = TablePrefix,
         AutoCreateSchema = AutoCreateSchema,
         UseClientClock = UseClientClock
      };
}
