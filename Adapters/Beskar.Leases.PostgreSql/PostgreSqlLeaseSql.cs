using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;
using Beskar.Leases.Contracts.Primitives;

namespace Beskar.Leases.PostgreSql;

/// <summary>
/// Generates strictly validated, injection-free PostgreSQL DDL and single-roundtrip atomic CTE SQL statements
/// for <see cref="PostgreSqlLeaseStore"/>.
/// </summary>
public sealed class PostgreSqlLeaseSql
{
   private const int MaxTablePrefixLength = 44;

   internal const string ServerClockCteSql = """
      clk AS MATERIALIZED (
         SELECT COALESCE(
            @now,
            621355968000000000::BIGINT
            + FLOOR(EXTRACT(EPOCH FROM DATE_TRUNC('second', ts)))::BIGINT * 10000000::BIGINT
            + (TRUNC(EXTRACT(MICROSECONDS FROM ts))::BIGINT % 1000000) * 10::BIGINT
         ) AS now_ticks
         FROM (SELECT clock_timestamp() AS ts) s
      )
      """;

   /// <summary>Initializes a new <see cref="PostgreSqlLeaseSql"/>.</summary>
   public PostgreSqlLeaseSql(string schemaName = "public", string tablePrefix = "beskar_leases", bool useUnloggedTables = false)
   {
      ValidateIdentifier(schemaName, nameof(schemaName));
      ValidateTablePrefix(tablePrefix, nameof(tablePrefix));

      SchemaName = schemaName;
      TablePrefix = tablePrefix;
      UseUnloggedTables = useUnloggedTables;
      FencesTable = $"\"{schemaName}\".\"{tablePrefix}_fences\"";
      HoldersTable = $"\"{schemaName}\".\"{tablePrefix}_holders\"";

      var unloggedHolders = useUnloggedTables ? "UNLOGGED " : string.Empty;
      var expIndex = $"\"ix_{tablePrefix}_holders_expires\"";
      var ownerIndex = $"\"ix_{tablePrefix}_holders_owner\"";

      CreateSchemaSql = $"""
         CREATE TABLE IF NOT EXISTS {FencesTable} (
            resource_kind SMALLINT NOT NULL,
            resource_scope TEXT NOT NULL,
            resource_key TEXT NOT NULL,
            last_fencing_token BIGINT NOT NULL,
            PRIMARY KEY (resource_kind, resource_scope, resource_key)
         );

         CREATE {unloggedHolders}TABLE IF NOT EXISTS {HoldersTable} (
            resource_kind SMALLINT NOT NULL,
            resource_scope TEXT NOT NULL,
            resource_key TEXT NOT NULL,
            lease_id TEXT NOT NULL,
            owner_id TEXT NOT NULL,
            mode SMALLINT NOT NULL,
            fencing_token BIGINT NOT NULL,
            acquired_at_ticks BIGINT NOT NULL,
            expires_at_ticks BIGINT NOT NULL,
            max_concurrency INT NOT NULL,
            metadata TEXT NULL,
            PRIMARY KEY (resource_kind, resource_scope, resource_key, lease_id)
         );

         CREATE INDEX IF NOT EXISTS {expIndex} ON {HoldersTable} (expires_at_ticks);
         CREATE INDEX IF NOT EXISTS {ownerIndex} ON {HoldersTable} (owner_id);
         """;

      AdvisoryXactLockSql = "SELECT pg_advisory_xact_lock(@lockClassId, @lockObjId);";

      TryAcquireAtomicSql = $"""
         WITH {ServerClockCteSql},
         bounds AS (
            SELECT now_ticks,
                   CASE WHEN @ttlTicks >= 3155378975999999999::BIGINT - now_ticks
                        THEN 3155378975999999999::BIGINT
                        ELSE now_ticks + @ttlTicks
                   END AS expires_ticks
            FROM clk
         ),
         live AS (
            SELECT h.lease_id, h.mode, h.max_concurrency
            FROM {HoldersTable} h
            CROSS JOIN bounds b
            WHERE h.resource_kind = @kind AND h.resource_scope = @scope AND h.resource_key = @key
              AND h.expires_at_ticks > b.now_ticks
         ),
         summary AS (
            SELECT COUNT(*)::INT AS active_count,
                   COALESCE(MIN(mode), 0)::SMALLINT AS active_mode,
                   COALESCE(MIN(max_concurrency), @maxConc)::INT AS active_max,
                   COALESCE(BOOL_OR(lease_id = @leaseId), FALSE) AS duplicate_lease_id
            FROM live
         ),
         decision AS (
            SELECT active_count,
                   (NOT duplicate_lease_id
                    AND (active_count = 0
                         OR (@mode = 2 AND active_mode = 2)
                         OR (@mode = 3 AND active_mode = 3 AND active_count < LEAST(active_max, @maxConc)))) AS granted
            FROM summary
         ),
         pruned AS (
            DELETE FROM {HoldersTable} h
            USING bounds b, decision d
            WHERE h.resource_kind = @kind AND h.resource_scope = @scope AND h.resource_key = @key
              AND h.expires_at_ticks <= b.now_ticks
              AND (NOT d.granted OR h.lease_id <> @leaseId)
         ),
         fence AS (
            INSERT INTO {FencesTable} (resource_kind, resource_scope, resource_key, last_fencing_token)
            SELECT @kind, @scope, @key, 1 FROM decision WHERE granted
            ON CONFLICT (resource_kind, resource_scope, resource_key) DO UPDATE
            SET last_fencing_token = {FencesTable}.last_fencing_token + 1
            RETURNING last_fencing_token
         ),
         ins AS (
            INSERT INTO {HoldersTable}
               (resource_kind, resource_scope, resource_key, lease_id, owner_id, mode, fencing_token, acquired_at_ticks, expires_at_ticks, max_concurrency, metadata)
            SELECT @kind, @scope, @key, @leaseId, @ownerId, @mode, f.last_fencing_token, b.now_ticks, b.expires_ticks, @maxConc, @meta
            FROM fence f
            CROSS JOIN bounds b
            ON CONFLICT (resource_kind, resource_scope, resource_key, lease_id) DO UPDATE
            SET owner_id = EXCLUDED.owner_id,
                mode = EXCLUDED.mode,
                fencing_token = EXCLUDED.fencing_token,
                acquired_at_ticks = EXCLUDED.acquired_at_ticks,
                expires_at_ticks = EXCLUDED.expires_at_ticks,
                max_concurrency = EXCLUDED.max_concurrency,
                metadata = EXCLUDED.metadata
            RETURNING fencing_token
         )
         SELECT d.granted,
                COALESCE((SELECT fencing_token FROM ins), 0::BIGINT) AS fencing_token,
                CASE WHEN d.granted THEN d.active_count + 1 ELSE d.active_count END AS active_holders,
                b.now_ticks AS acquired_at_ticks,
                b.expires_ticks AS expires_at_ticks
         FROM decision d
         CROSS JOIN bounds b;
         """;

      UpgradeAtomicSql = $"""
         WITH {ServerClockCteSql},
         bounds AS (
            SELECT now_ticks,
                   CASE WHEN @ttlTicks >= 3155378975999999999::BIGINT - now_ticks
                        THEN 3155378975999999999::BIGINT
                        ELSE now_ticks + @ttlTicks
                   END AS expires_ticks
            FROM clk
         ),
         pruned AS (
            DELETE FROM {HoldersTable} h
            USING bounds b
            WHERE h.resource_kind = @kind AND h.resource_scope = @scope AND h.resource_key = @key
              AND h.expires_at_ticks <= b.now_ticks
         ),
         live AS (
            SELECT h.lease_id, h.owner_id, h.mode, h.fencing_token, h.acquired_at_ticks
            FROM {HoldersTable} h
            CROSS JOIN bounds b
            WHERE h.resource_kind = @kind AND h.resource_scope = @scope AND h.resource_key = @key
              AND h.expires_at_ticks > b.now_ticks
         ),
         target AS (
            SELECT owner_id, mode, acquired_at_ticks
            FROM live
            WHERE lease_id = @leaseId AND fencing_token = @token
         ),
         eval AS (
            SELECT
               CASE
                  WHEN NOT EXISTS (SELECT 1 FROM target) THEN 0
                  WHEN (SELECT mode FROM target) <> 2 THEN 1
                  WHEN (SELECT COUNT(*) FROM live) > 1 THEN 2
                  ELSE 3
               END AS status,
               COALESCE((SELECT owner_id FROM target), '') AS owner_id,
               COALESCE((SELECT acquired_at_ticks FROM target), 0::BIGINT) AS acquired_at_ticks
         ),
         fence AS (
            UPDATE {FencesTable}
            SET last_fencing_token = last_fencing_token + 1
            WHERE resource_kind = @kind AND resource_scope = @scope AND resource_key = @key
              AND EXISTS (SELECT 1 FROM eval WHERE status = 3)
            RETURNING last_fencing_token
         ),
         upd AS (
            UPDATE {HoldersTable} h
            SET mode = 1,
                fencing_token = (SELECT last_fencing_token FROM fence),
                expires_at_ticks = b.expires_ticks,
                max_concurrency = 1
            FROM bounds b
            WHERE h.resource_kind = @kind AND h.resource_scope = @scope AND h.resource_key = @key
              AND h.lease_id = @leaseId AND h.fencing_token = @token
              AND EXISTS (SELECT 1 FROM fence)
            RETURNING h.fencing_token
         )
         SELECT e.status,
                e.owner_id,
                e.acquired_at_ticks,
                COALESCE((SELECT fencing_token FROM upd), 0::BIGINT) AS new_token,
                b.expires_ticks AS expires_at_ticks
         FROM eval e
         CROSS JOIN bounds b;
         """;

      DowngradeAtomicSql = $"""
         WITH {ServerClockCteSql},
         bounds AS (
            SELECT now_ticks,
                   CASE WHEN @ttlTicks >= 3155378975999999999::BIGINT - now_ticks
                        THEN 3155378975999999999::BIGINT
                        ELSE now_ticks + @ttlTicks
                   END AS expires_ticks
            FROM clk
         ),
         pruned AS (
            DELETE FROM {HoldersTable} h
            USING bounds b
            WHERE h.resource_kind = @kind AND h.resource_scope = @scope AND h.resource_key = @key
              AND h.expires_at_ticks <= b.now_ticks
         ),
         target AS (
            SELECT h.owner_id, h.mode, h.acquired_at_ticks
            FROM {HoldersTable} h
            CROSS JOIN bounds b
            WHERE h.resource_kind = @kind AND h.resource_scope = @scope AND h.resource_key = @key
              AND h.lease_id = @leaseId AND h.fencing_token = @token
              AND h.expires_at_ticks > b.now_ticks
         ),
         eval AS (
            SELECT
               CASE
                  WHEN NOT EXISTS (SELECT 1 FROM target) THEN 0
                  WHEN (SELECT mode FROM target) <> 1 THEN 1
                  ELSE 3
               END AS status,
               COALESCE((SELECT owner_id FROM target), '') AS owner_id,
               COALESCE((SELECT acquired_at_ticks FROM target), 0::BIGINT) AS acquired_at_ticks
         ),
         fence AS (
            UPDATE {FencesTable}
            SET last_fencing_token = last_fencing_token + 1
            WHERE resource_kind = @kind AND resource_scope = @scope AND resource_key = @key
              AND EXISTS (SELECT 1 FROM eval WHERE status = 3)
            RETURNING last_fencing_token
         ),
         upd AS (
            UPDATE {HoldersTable} h
            SET mode = 2,
                fencing_token = (SELECT last_fencing_token FROM fence),
                expires_at_ticks = b.expires_ticks,
                max_concurrency = 1
            FROM bounds b
            WHERE h.resource_kind = @kind AND h.resource_scope = @scope AND h.resource_key = @key
              AND h.lease_id = @leaseId AND h.fencing_token = @token
              AND EXISTS (SELECT 1 FROM fence)
            RETURNING h.fencing_token
         )
         SELECT e.status,
                e.owner_id,
                e.acquired_at_ticks,
                COALESCE((SELECT fencing_token FROM upd), 0::BIGINT) AS new_token,
                b.expires_ticks AS expires_at_ticks
         FROM eval e
         CROSS JOIN bounds b;
         """;

      RenewSql = $"""
         WITH {ServerClockCteSql}
         UPDATE {HoldersTable} h
         SET expires_at_ticks = CASE WHEN @ttlTicks >= 3155378975999999999::BIGINT - clk.now_ticks
                                     THEN 3155378975999999999::BIGINT
                                     ELSE clk.now_ticks + @ttlTicks
                                END
         FROM clk
         WHERE h.resource_kind = @kind
            AND h.resource_scope = @scope
            AND h.resource_key = @key
            AND h.lease_id = @leaseId
            AND h.fencing_token = @token
            AND h.expires_at_ticks > clk.now_ticks
         RETURNING h.expires_at_ticks;
         """;

      ReleaseSql = $"""
         WITH {ServerClockCteSql}
         DELETE FROM {HoldersTable} h
         USING clk
         WHERE h.resource_kind = @kind
            AND h.resource_scope = @scope
            AND h.resource_key = @key
            AND h.lease_id = @leaseId
            AND h.fencing_token = @token
            AND h.expires_at_ticks > clk.now_ticks;
         """;

      ForceRevokeAllSql = $"""
         WITH {ServerClockCteSql}
         DELETE FROM {HoldersTable} h
         USING clk
         WHERE h.resource_kind = @kind
            AND h.resource_scope = @scope
            AND h.resource_key = @key
            AND h.expires_at_ticks > clk.now_ticks;
         """;

      ForceRevokeSingleSql = $"""
         WITH {ServerClockCteSql}
         DELETE FROM {HoldersTable} h
         USING clk
         WHERE h.resource_kind = @kind
            AND h.resource_scope = @scope
            AND h.resource_key = @key
            AND h.lease_id = @leaseId
            AND h.expires_at_ticks > clk.now_ticks;
         """;

      RevokeByOwnerSql = $"""
         WITH {ServerClockCteSql}
         DELETE FROM {HoldersTable} h
         USING clk
         WHERE h.owner_id = @ownerId
            AND h.expires_at_ticks > clk.now_ticks
         RETURNING h.resource_kind, h.resource_scope, h.resource_key;
         """;

      InspectSql = $"""
         WITH {ServerClockCteSql}
         SELECT h.resource_kind, h.resource_scope, h.resource_key, h.lease_id, h.owner_id, h.mode, h.fencing_token, h.acquired_at_ticks, h.expires_at_ticks, h.max_concurrency, h.metadata
         FROM {HoldersTable} h
         CROSS JOIN clk
         WHERE h.resource_kind = @kind AND h.resource_scope = @scope AND h.resource_key = @key AND h.expires_at_ticks > clk.now_ticks;
         """;

      ListActiveSql = $"""
         WITH {ServerClockCteSql}
         SELECT h.resource_kind, h.resource_scope, h.resource_key, h.lease_id, h.owner_id, h.mode, h.fencing_token, h.acquired_at_ticks, h.expires_at_ticks, h.max_concurrency, h.metadata
         FROM {HoldersTable} h
         CROSS JOIN clk
         WHERE h.expires_at_ticks > clk.now_ticks
            AND (@kind IS NULL OR h.resource_kind = @kind);
         """;

      ListByOwnerSql = $"""
         WITH {ServerClockCteSql}
         SELECT h.resource_kind, h.resource_scope, h.resource_key, h.lease_id, h.owner_id, h.mode, h.fencing_token, h.acquired_at_ticks, h.expires_at_ticks, h.max_concurrency, h.metadata
         FROM {HoldersTable} h
         CROSS JOIN clk
         WHERE h.owner_id = @ownerId AND h.expires_at_ticks > clk.now_ticks;
         """;

      PurgeExpiredSql = $"""
         WITH {ServerClockCteSql}
         DELETE FROM {HoldersTable} h
         USING clk
         WHERE h.expires_at_ticks <= clk.now_ticks;
         """;
   }

   /// <summary>Gets the validated PostgreSQL schema name.</summary>
   public string SchemaName { get; }

   /// <summary>Gets the validated table prefix.</summary>
   public string TablePrefix { get; }

   /// <summary>Gets a value indicating whether the active-holders table is created as <c>UNLOGGED</c>.</summary>
   public bool UseUnloggedTables { get; }

   /// <summary>Gets the quoted fencing-watermark table identifier.</summary>
   public string FencesTable { get; }

   /// <summary>Gets the quoted active-holders table identifier.</summary>
   public string HoldersTable { get; }

   /// <summary>Gets the schema creation DDL statement.</summary>
   public string CreateSchemaSql { get; }

   /// <summary>Gets the transaction-scoped two-integer advisory serialization lock statement.</summary>
   public string AdvisoryXactLockSql { get; }

   /// <summary>Gets the single-roundtrip atomic CTE acquisition statement.</summary>
   public string TryAcquireAtomicSql { get; }

   /// <summary>Gets the single-roundtrip atomic CTE read-to-exclusive upgrade statement.</summary>
   public string UpgradeAtomicSql { get; }

   /// <summary>Gets the single-roundtrip atomic CTE exclusive-to-read downgrade statement.</summary>
   public string DowngradeAtomicSql { get; }

   /// <summary>Gets the fencing-token guarded renewal statement.</summary>
   public string RenewSql { get; }

   /// <summary>Gets the fencing-token guarded release statement.</summary>
   public string ReleaseSql { get; }

   /// <summary>Gets the force-revoke-all statement.</summary>
   public string ForceRevokeAllSql { get; }

   /// <summary>Gets the force-revoke-single statement.</summary>
   public string ForceRevokeSingleSql { get; }

   /// <summary>Gets the bulk revoke-by-owner statement returning affected resources.</summary>
   public string RevokeByOwnerSql { get; }

   /// <summary>Gets the inspect resource statement.</summary>
   public string InspectSql { get; }

   /// <summary>Gets the active listing statement.</summary>
   public string ListActiveSql { get; }

   /// <summary>Gets the active listing by owner statement.</summary>
   public string ListByOwnerSql { get; }

   /// <summary>Gets the global expired-entry purge statement.</summary>
   public string PurgeExpiredSql { get; }

   internal static (int ClassId, int ObjId) ComputeTransactionLockKey(
      string schemaName,
      string tablePrefix,
      LeaseResource resource)
   {
      Span<byte> resourceHash = stackalloc byte[32];
      resource.ComputeSha256(resourceHash);

      Span<byte> combined = stackalloc byte[160];
      var prefixBytes = Encoding.UTF8.GetBytes($"bsklse:pg:tx:{schemaName}:{tablePrefix}:");
      var totalLen = prefixBytes.Length + 32;
      Span<byte> buffer = totalLen <= combined.Length ? combined[..totalLen] : new byte[totalLen];
      prefixBytes.CopyTo(buffer);
      resourceHash.CopyTo(buffer[prefixBytes.Length..]);

      Span<byte> digest = stackalloc byte[32];
      SHA256.HashData(buffer, digest);

      return (BinaryPrimitives.ReadInt32LittleEndian(digest[..4]), BinaryPrimitives.ReadInt32LittleEndian(digest.Slice(4, 4)));
   }

   internal static (int ClassId, int ObjId) ComputeSchemaLockKey(string schemaName, string tablePrefix, string purpose)
   {
      var input = Encoding.UTF8.GetBytes($"bsklse:pg:{purpose}:{schemaName}:{tablePrefix}");
      Span<byte> digest = stackalloc byte[32];
      SHA256.HashData(input, digest);

      return (BinaryPrimitives.ReadInt32LittleEndian(digest[..4]), BinaryPrimitives.ReadInt32LittleEndian(digest.Slice(4, 4)));
   }

   internal static void ValidateTablePrefix(string identifier, string paramName)
   {
      if (string.IsNullOrWhiteSpace(identifier) || identifier.Length > MaxTablePrefixLength)
      {
         throw new ArgumentException($"PostgreSQL table prefix must be 1 to {MaxTablePrefixLength} characters so generated index names fit within 63 bytes.", paramName);
      }

      ValidateIdentifierCharacters(identifier, paramName);
   }

   internal static void ValidateIdentifier(string identifier, string paramName)
   {
      if (string.IsNullOrWhiteSpace(identifier) || identifier.Length > 48)
      {
         throw new ArgumentException("PostgreSQL identifier must be 1 to 48 characters.", paramName);
      }

      ValidateIdentifierCharacters(identifier, paramName);
   }

   private static void ValidateIdentifierCharacters(string identifier, string paramName)
   {
      for (var i = 0; i < identifier.Length; i++)
      {
         var ch = identifier[i];
         var valid = (ch >= 'a' && ch <= 'z')
            || (ch >= 'A' && ch <= 'Z')
            || ch == '_'
            || (i > 0 && ch >= '0' && ch <= '9');

         if (!valid)
         {
            throw new ArgumentException($"PostgreSQL identifier '{identifier}' contains invalid character '{ch}'.", paramName);
         }
      }
   }
}
