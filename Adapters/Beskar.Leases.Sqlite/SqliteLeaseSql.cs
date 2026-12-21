namespace Beskar.Leases.Sqlite;

/// <summary>
/// Generates strictly validated, injection-free SQLite DDL and parameterized DML statements
/// for <see cref="SqliteLeaseStore"/>.
/// </summary>
public sealed class SqliteLeaseSql
{
   /// <summary>Initializes a new <see cref="SqliteLeaseSql"/>.</summary>
   public SqliteLeaseSql(string tablePrefix = "beskar_leases")
   {
      ValidateIdentifier(tablePrefix, nameof(tablePrefix));

      TablePrefix = tablePrefix;
      FencesTable = $"\"{tablePrefix}_fences\"";
      HoldersTable = $"\"{tablePrefix}_holders\"";

      var expiresIdx = $"\"ix_{tablePrefix}_holders_expires\"";
      var ownerIdx = $"\"ix_{tablePrefix}_holders_owner\"";

      CreateSchemaSql = $"""
         CREATE TABLE IF NOT EXISTS {FencesTable} (
            resource_kind INTEGER NOT NULL,
            resource_scope TEXT NOT NULL,
            resource_key TEXT NOT NULL,
            last_fencing_token INTEGER NOT NULL,
            PRIMARY KEY (resource_kind, resource_scope, resource_key)
         ) WITHOUT ROWID;

         CREATE TABLE IF NOT EXISTS {HoldersTable} (
            resource_kind INTEGER NOT NULL,
            resource_scope TEXT NOT NULL,
            resource_key TEXT NOT NULL,
            lease_id TEXT NOT NULL,
            owner_id TEXT NOT NULL,
            mode INTEGER NOT NULL,
            fencing_token INTEGER NOT NULL,
            acquired_at_ticks INTEGER NOT NULL,
            expires_at_ticks INTEGER NOT NULL,
            max_concurrency INTEGER NOT NULL,
            metadata TEXT NULL,
            PRIMARY KEY (resource_kind, resource_scope, resource_key, lease_id)
         ) WITHOUT ROWID;

         CREATE INDEX IF NOT EXISTS {expiresIdx} ON {HoldersTable} (expires_at_ticks);
         CREATE INDEX IF NOT EXISTS {ownerIdx} ON {HoldersTable} (owner_id);
         """;

      PruneResourceExpiredSql = $"""
         DELETE FROM {HoldersTable}
         WHERE resource_kind = @kind AND resource_scope = @scope AND resource_key = @key AND expires_at_ticks <= @now;
         """;

      SelectActiveModesSql = $"""
         SELECT mode, max_concurrency, lease_id
         FROM {HoldersTable}
         WHERE resource_kind = @kind AND resource_scope = @scope AND resource_key = @key;
         """;

      SelectHoldersForUpgradeSql = $"""
         SELECT lease_id, owner_id, mode, fencing_token, acquired_at_ticks
         FROM {HoldersTable}
         WHERE resource_kind = @kind AND resource_scope = @scope AND resource_key = @key;
         """;

      SelectHolderForDowngradeSql = $"""
         SELECT owner_id, mode, acquired_at_ticks
         FROM {HoldersTable}
         WHERE resource_kind = @kind AND resource_scope = @scope AND resource_key = @key
            AND lease_id = @leaseId AND fencing_token = @token;
         """;

      IncrementFenceSql = $"""
         INSERT INTO {FencesTable} (resource_kind, resource_scope, resource_key, last_fencing_token)
         VALUES (@kind, @scope, @key, 1)
         ON CONFLICT (resource_kind, resource_scope, resource_key) DO UPDATE
         SET last_fencing_token = last_fencing_token + 1
         RETURNING last_fencing_token;
         """;

      InsertHolderSql = $"""
         INSERT INTO {HoldersTable}
            (resource_kind, resource_scope, resource_key, lease_id, owner_id, mode, fencing_token, acquired_at_ticks, expires_at_ticks, max_concurrency, metadata)
         VALUES
            (@kind, @scope, @key, @leaseId, @ownerId, @mode, @token, @acquired, @expires, @maxConc, @meta);
         """;

      UpdateHolderModeSql = $"""
         UPDATE {HoldersTable}
         SET mode = @newMode, fencing_token = @newToken, expires_at_ticks = @newExpires, max_concurrency = 1
         WHERE resource_kind = @kind AND resource_scope = @scope AND resource_key = @key AND lease_id = @leaseId;
         """;

      RenewSql = $"""
         UPDATE {HoldersTable}
         SET expires_at_ticks = @newExpires
         WHERE resource_kind = @kind
            AND resource_scope = @scope
            AND resource_key = @key
            AND lease_id = @leaseId
            AND fencing_token = @token
            AND expires_at_ticks > @now;
         """;

      ReleaseSql = $"""
         DELETE FROM {HoldersTable}
         WHERE resource_kind = @kind
            AND resource_scope = @scope
            AND resource_key = @key
            AND lease_id = @leaseId
            AND fencing_token = @token
            AND expires_at_ticks > @now;
         """;

      ForceRevokeAllSql = $"""
         DELETE FROM {HoldersTable}
         WHERE resource_kind = @kind AND resource_scope = @scope AND resource_key = @key AND expires_at_ticks > @now;
         """;

      ForceRevokeSingleSql = $"""
         DELETE FROM {HoldersTable}
         WHERE resource_kind = @kind AND resource_scope = @scope AND resource_key = @key AND lease_id = @leaseId AND expires_at_ticks > @now;
         """;

      RevokeByOwnerSql = $"""
         DELETE FROM {HoldersTable}
         WHERE owner_id = @ownerId AND expires_at_ticks > @now
         RETURNING resource_kind, resource_scope, resource_key;
         """;

      InspectSql = $"""
         SELECT resource_kind, resource_scope, resource_key, lease_id, owner_id, mode, fencing_token, acquired_at_ticks, expires_at_ticks, max_concurrency, metadata
         FROM {HoldersTable}
         WHERE resource_kind = @kind AND resource_scope = @scope AND resource_key = @key AND expires_at_ticks > @now;
         """;

      ListActiveSql = $"""
         SELECT resource_kind, resource_scope, resource_key, lease_id, owner_id, mode, fencing_token, acquired_at_ticks, expires_at_ticks, max_concurrency, metadata
         FROM {HoldersTable}
         WHERE expires_at_ticks > @now
            AND (@kind IS NULL OR resource_kind = @kind);
         """;

      ListByOwnerSql = $"""
         SELECT resource_kind, resource_scope, resource_key, lease_id, owner_id, mode, fencing_token, acquired_at_ticks, expires_at_ticks, max_concurrency, metadata
         FROM {HoldersTable}
         WHERE owner_id = @ownerId AND expires_at_ticks > @now;
         """;

      PurgeExpiredSql = $"DELETE FROM {HoldersTable} WHERE expires_at_ticks <= @now;";
   }

   /// <summary>Gets the validated table prefix.</summary>
   public string TablePrefix { get; }

   /// <summary>Gets the quoted fencing-watermark table identifier.</summary>
   public string FencesTable { get; }

   /// <summary>Gets the quoted active-holders table identifier.</summary>
   public string HoldersTable { get; }

   /// <summary>Gets the schema creation DDL statement.</summary>
   public string CreateSchemaSql { get; }

   /// <summary>Gets the per-resource expired-holder cleanup statement.</summary>
   public string PruneResourceExpiredSql { get; }

   /// <summary>Gets the active mode query statement.</summary>
   public string SelectActiveModesSql { get; }

   /// <summary>Gets the upgrade holder query statement.</summary>
   public string SelectHoldersForUpgradeSql { get; }

   /// <summary>Gets the downgrade holder query statement.</summary>
   public string SelectHolderForDowngradeSql { get; }

   /// <summary>Gets the monotonic fencing token increment statement.</summary>
   public string IncrementFenceSql { get; }

   /// <summary>Gets the holder insert statement.</summary>
   public string InsertHolderSql { get; }

   /// <summary>Gets the holder mode/token update statement.</summary>
   public string UpdateHolderModeSql { get; }

   /// <summary>Gets the fencing-token guarded renewal statement.</summary>
   public string RenewSql { get; }

   /// <summary>Gets the fencing-token guarded release statement.</summary>
   public string ReleaseSql { get; }

   /// <summary>Gets the force-revoke-all statement.</summary>
   public string ForceRevokeAllSql { get; }

   /// <summary>Gets the force-revoke-single statement.</summary>
   public string ForceRevokeSingleSql { get; }

   /// <summary>Gets the bulk revoke-by-owner statement.</summary>
   public string RevokeByOwnerSql { get; }

   /// <summary>Gets the inspect statement.</summary>
   public string InspectSql { get; }

   /// <summary>Gets the active listing statement.</summary>
   public string ListActiveSql { get; }

   /// <summary>Gets the owner listing statement.</summary>
   public string ListByOwnerSql { get; }

   /// <summary>Gets the global expired-entry purge statement.</summary>
   public string PurgeExpiredSql { get; }

   internal static void ValidateIdentifier(string identifier, string paramName)
   {
      if (string.IsNullOrWhiteSpace(identifier) || identifier.Length > 48)
      {
         throw new ArgumentException("SQLite table prefix must be 1 to 48 characters.", paramName);
      }

      for (var i = 0; i < identifier.Length; i++)
      {
         var ch = identifier[i];
         var valid = (ch >= 'a' && ch <= 'z')
            || (ch >= 'A' && ch <= 'Z')
            || ch == '_'
            || (i > 0 && ch >= '0' && ch <= '9');

         if (!valid)
         {
            throw new ArgumentException($"SQLite identifier '{identifier}' contains invalid character '{ch}'.", paramName);
         }
      }
   }
}
