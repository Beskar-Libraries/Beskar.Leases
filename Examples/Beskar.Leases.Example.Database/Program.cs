using System.Globalization;
using Beskar.Leases.Contracts.Enums;
using Beskar.Leases.Contracts.Models;
using Beskar.Leases.Contracts.Primitives;
using Beskar.Leases.Execution;
using Beskar.Leases.PostgreSql;
using Beskar.Leases.Sqlite;
using Beskar.Leases.SqlServer;

Console.WriteLine("=== Beskar.Leases Database Adapters Example (SQLite / PostgreSQL / SQL Server) ===");
Console.WriteLine();

var tempDir = Path.Combine(Path.GetTempPath(), $"beskar-leases-example-{Guid.NewGuid():N}");
Directory.CreateDirectory(tempDir);
var dbPath = Path.Combine(tempDir, "leases.db");

try
{
   Console.WriteLine($"[1] Live SQLite WAL multi-node lease store ({dbPath})...");

   await using (var node1 = LeaseManager.CreateBuilder()
      .WithOwnerId("sqlite-worker-1")
      .UseSqliteFile(dbPath)
      .WithAutoRenew(false)
      .Build())
   await using (var node2 = LeaseManager.CreateBuilder()
      .WithOwnerId("sqlite-worker-2")
      .UseSqliteFile(dbPath)
      .WithAutoRenew(false)
      .Build())
   {
      var invoice = LeaseResource.Entity("invoice", "inv-2026-001");
      await using var lease1 = (await node1.AcquireAsync(invoice)).Success!;
      var blocked = await node2.TryAcquireAsync(invoice);
      Console.WriteLine(string.Create(
         CultureInfo.InvariantCulture,
         $"    Node 1 acquired {invoice} (fence #{lease1.FencingToken.Value}); Node 2 contended={blocked.Failed} ({blocked.Error.Code})"));

      var table = LeaseResource.Table("public", "ledger");
      await using var reader = (await node1.AcquireAsync(table, LeaseMode.Read)).Success!;
      var upgraded = await reader.UpgradeToWriteAsync();
      Console.WriteLine(string.Create(
         CultureInfo.InvariantCulture,
         $"    SQLite atomic Reader -> Exclusive upgrade succeeded (fence #{upgraded.Success.Value})"));

      await lease1.DisposeAsync();
      await using var lease2 = (await node2.AcquireAsync(invoice)).Success!;
      Console.WriteLine(string.Create(
         CultureInfo.InvariantCulture,
         $"    After release, Node 2 acquired {invoice} with strictly higher fence #{lease2.FencingToken.Value}"));
   }

   await using (var restarted = LeaseManager.CreateBuilder()
      .WithOwnerId("sqlite-worker-restarted")
      .UseSqliteFile(dbPath)
      .WithAutoRenew(false)
      .Build())
   {
      var invoice = LeaseResource.Entity("invoice", "inv-2026-001");
      await using var postRestart = (await restarted.AcquireAsync(invoice)).Success!;
      Console.WriteLine(string.Create(
         CultureInfo.InvariantCulture,
         $"    Restarted process preserved SQLite fencing monotonicity (fence #{postRestart.FencingToken.Value})"));
   }

   Console.WriteLine();
   Console.WriteLine("[2] PostgreSQL adapter (1-RTT pipelined CTE + LISTEN/NOTIFY + advisory locks)...");

   var pgConn = Environment.GetEnvironmentVariable("BESKAR_PG_CONN");

   if (!string.IsNullOrWhiteSpace(pgConn))
   {
      await using var pgManager = LeaseManager.CreateBuilder()
         .WithOwnerId("pg-example-node")
         .UsePostgreSqlStore(pgConn, o => o.UseUnloggedTables = true)
         .UsePostgreSqlListenNotify(pgConn)
         .WithAutoRenew(false)
         .Build();

      var pgRes = LeaseResource.Global("pg-example-job");
      await using var pgLease = (await pgManager.AcquireAsync(pgRes)).Success!;
      Console.WriteLine(string.Create(
         CultureInfo.InvariantCulture,
         $"    Live PostgreSQL lease acquired on {pgRes} (fence #{pgLease.FencingToken.Value})"));
   }
   else
   {
      var pgSql = new PostgreSqlLeaseSql(schemaName: "public", tablePrefix: "beskar_leases", useUnloggedTables: true);
      Console.WriteLine($"    Set BESKAR_PG_CONN to run live; precompiled UNLOGGED schema DDL ready ({pgSql.CreateSchemaSql.Length.ToString(CultureInfo.InvariantCulture)} chars).");
   }

   Console.WriteLine();
   Console.WriteLine("[3] SQL Server adapter (1-RTT fail-closed sp_getapplock T-SQL + session app locks)...");

   var sqlConn = Environment.GetEnvironmentVariable("BESKAR_SQLSERVER_CONN");

   if (!string.IsNullOrWhiteSpace(sqlConn))
   {
      await using var sqlManager = LeaseManager.CreateBuilder()
         .WithOwnerId("sqlserver-example-node")
         .UseSqlServerStore(sqlConn)
         .WithAutoRenew(false)
         .Build();

      var sqlRes = LeaseResource.Global("sqlserver-example-job");
      await using var sqlLease = (await sqlManager.AcquireAsync(sqlRes)).Success!;
      Console.WriteLine(string.Create(
         CultureInfo.InvariantCulture,
         $"    Live SQL Server lease acquired on {sqlRes} (fence #{sqlLease.FencingToken.Value})"));
   }
   else
   {
      var tSql = new SqlServerLeaseSql(schemaName: "dbo", tablePrefix: "BeskarLeases");
      Console.WriteLine($"    Set BESKAR_SQLSERVER_CONN to run live; precompiled fail-closed T-SQL DDL ready ({tSql.CreateSchemaSql.Length.ToString(CultureInfo.InvariantCulture)} chars).");
   }
}
finally
{
   try
   {
      Directory.Delete(tempDir, recursive: true);
   }
   catch
   {
      // ignored
   }
}
