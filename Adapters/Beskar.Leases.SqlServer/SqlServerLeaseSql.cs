namespace Beskar.Leases.SqlServer;

/// <summary>
/// Generates strictly validated, injection-free T-SQL DDL and single-roundtrip atomic transactional batches
/// serialized via fail-closed transaction-scoped <c>sp_getapplock</c> for <see cref="SqlServerLeaseStore"/>.
/// </summary>
public sealed class SqlServerLeaseSql
{
   /// <summary>Initializes a new <see cref="SqlServerLeaseSql"/>.</summary>
   public SqlServerLeaseSql(string schemaName = "dbo", string tablePrefix = "BeskarLeases")
   {
      ValidateIdentifier(schemaName, nameof(schemaName));
      ValidateIdentifier(tablePrefix, nameof(tablePrefix));

      SchemaName = schemaName;
      TablePrefix = tablePrefix;
      FencesTable = $"[{schemaName}].[{tablePrefix}_Fences]";
      HoldersTable = $"[{schemaName}].[{tablePrefix}_Holders]";

      var fencesName = $"{tablePrefix}_Fences";
      var holdersName = $"{tablePrefix}_Holders";
      var expIdx = $"IX_{tablePrefix}_Holders_Expires";
      var ownerIdx = $"IX_{tablePrefix}_Holders_Owner";

      CreateSchemaSql = $"""
         IF OBJECT_ID(N'{FencesTable}', N'U') IS NULL
         BEGIN
            CREATE TABLE {FencesTable} (
               ResourceKind TINYINT NOT NULL,
               ResourceScope NVARCHAR(256) NOT NULL,
               ResourceKey NVARCHAR(256) NOT NULL,
               LastFencingToken BIGINT NOT NULL,
               CONSTRAINT [PK_{fencesName}] PRIMARY KEY CLUSTERED (ResourceKind, ResourceScope, ResourceKey)
            );
         END;

         IF OBJECT_ID(N'{HoldersTable}', N'U') IS NULL
         BEGIN
            CREATE TABLE {HoldersTable} (
               ResourceKind TINYINT NOT NULL,
               ResourceScope NVARCHAR(256) NOT NULL,
               ResourceKey NVARCHAR(256) NOT NULL,
               LeaseId NVARCHAR(128) NOT NULL,
               OwnerId NVARCHAR(128) NOT NULL,
               Mode TINYINT NOT NULL,
               FencingToken BIGINT NOT NULL,
               AcquiredAtTicks BIGINT NOT NULL,
               ExpiresAtTicks BIGINT NOT NULL,
               MaxConcurrency INT NOT NULL,
               Metadata NVARCHAR(1024) NULL,
               CONSTRAINT [PK_{holdersName}] PRIMARY KEY CLUSTERED (ResourceKind, ResourceScope, ResourceKey, LeaseId)
            );

            CREATE NONCLUSTERED INDEX [{expIdx}] ON {HoldersTable} (ExpiresAtTicks);
            CREATE NONCLUSTERED INDEX [{ownerIdx}] ON {HoldersTable} (OwnerId);
         END;
         """;

      TryAcquireBatchSql = $"""
         SET NOCOUNT ON;
         SET XACT_ABORT ON;
         BEGIN TRAN;

         DECLARE @lockResult INT;
         EXEC @lockResult = sp_getapplock @Resource = @lockName, @LockMode = 'Exclusive', @LockOwner = 'Transaction', @LockTimeout = 30000;
         IF @lockResult < 0
         BEGIN
            ROLLBACK TRAN;
            THROW 50001, N'Failed to acquire SQL Server transaction serialization lock.', 1;
         END;

         IF NOT EXISTS (
            SELECT 1 FROM {FencesTable}
            WHERE ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key
         )
         BEGIN
            INSERT INTO {FencesTable} (ResourceKind, ResourceScope, ResourceKey, LastFencingToken)
            VALUES (@kind, @scope, @key, 0);
         END;

         DELETE FROM {HoldersTable}
         WHERE ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key AND ExpiresAtTicks <= @now;

         DECLARE @activeCount INT = 0;
         DECLARE @activeMode TINYINT = 0;
         DECLARE @activeMax INT = @maxConc;

         SELECT @activeCount = COUNT(*),
                @activeMode = ISNULL(MIN(Mode), 0),
                @activeMax = ISNULL(MIN(MaxConcurrency), @maxConc)
         FROM {HoldersTable}
         WHERE ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key;

         DECLARE @effectiveCap INT = CASE WHEN @activeMax < @maxConc THEN @activeMax ELSE @maxConc END;

         IF @activeCount = 0
            OR (@mode = 2 AND @activeMode = 2)
            OR (@mode = 3 AND @activeMode = 3 AND @activeCount < @effectiveCap)
         BEGIN
            DECLARE @newToken BIGINT;

            UPDATE {FencesTable}
            SET @newToken = LastFencingToken = LastFencingToken + 1
            WHERE ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key;

            INSERT INTO {HoldersTable}
               (ResourceKind, ResourceScope, ResourceKey, LeaseId, OwnerId, Mode, FencingToken, AcquiredAtTicks, ExpiresAtTicks, MaxConcurrency, Metadata)
            VALUES
               (@kind, @scope, @key, @leaseId, @ownerId, @mode, @newToken, @acquired, @expires, @maxConc, @meta);

            COMMIT TRAN;
            SELECT CAST(1 AS BIT) AS Granted, @newToken AS FencingToken, @activeCount + 1 AS ActiveHolders;
         END
         ELSE
         BEGIN
            COMMIT TRAN;
            SELECT CAST(0 AS BIT) AS Granted, CAST(0 AS BIGINT) AS FencingToken, @activeCount AS ActiveHolders;
         END;
         """;

      UpgradeBatchSql = $"""
         SET NOCOUNT ON;
         SET XACT_ABORT ON;
         BEGIN TRAN;

         DECLARE @lockResult INT;
         EXEC @lockResult = sp_getapplock @Resource = @lockName, @LockMode = 'Exclusive', @LockOwner = 'Transaction', @LockTimeout = 30000;
         IF @lockResult < 0
         BEGIN
            ROLLBACK TRAN;
            THROW 50001, N'Failed to acquire SQL Server transaction serialization lock.', 1;
         END;

         DELETE FROM {HoldersTable}
         WHERE ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key AND ExpiresAtTicks <= @now;

         DECLARE @totalCount INT = 0;
         DECLARE @holderMode TINYINT = 0;
         DECLARE @ownerId NVARCHAR(128) = N'';
         DECLARE @acquiredTicks BIGINT = 0;
         DECLARE @found BIT = 0;

         SELECT @totalCount = COUNT(*)
         FROM {HoldersTable}
         WHERE ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key;

         SELECT @found = 1, @holderMode = Mode, @ownerId = OwnerId, @acquiredTicks = AcquiredAtTicks
         FROM {HoldersTable}
         WHERE ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key
            AND LeaseId = @leaseId AND FencingToken = @token;

         IF @found = 0
         BEGIN
            COMMIT TRAN;
            SELECT 0 AS Status, N'' AS OwnerId, CAST(0 AS BIGINT) AS AcquiredAtTicks, CAST(0 AS BIGINT) AS NewToken;
         END
         ELSE IF @holderMode <> 2
         BEGIN
            COMMIT TRAN;
            SELECT 1 AS Status, @ownerId AS OwnerId, @acquiredTicks AS AcquiredAtTicks, CAST(0 AS BIGINT) AS NewToken;
         END
         ELSE IF @totalCount > 1
         BEGIN
            COMMIT TRAN;
            SELECT 2 AS Status, @ownerId AS OwnerId, @acquiredTicks AS AcquiredAtTicks, CAST(0 AS BIGINT) AS NewToken;
         END
         ELSE
         BEGIN
            DECLARE @newToken BIGINT;

            UPDATE {FencesTable}
            SET @newToken = LastFencingToken = LastFencingToken + 1
            WHERE ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key;

            UPDATE {HoldersTable}
            SET Mode = 1, FencingToken = @newToken, ExpiresAtTicks = @newExpires, MaxConcurrency = 1
            WHERE ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key
               AND LeaseId = @leaseId AND FencingToken = @token;

            COMMIT TRAN;
            SELECT 3 AS Status, @ownerId AS OwnerId, @acquiredTicks AS AcquiredAtTicks, @newToken AS NewToken;
         END;
         """;

      DowngradeBatchSql = $"""
         SET NOCOUNT ON;
         SET XACT_ABORT ON;
         BEGIN TRAN;

         DECLARE @lockResult INT;
         EXEC @lockResult = sp_getapplock @Resource = @lockName, @LockMode = 'Exclusive', @LockOwner = 'Transaction', @LockTimeout = 30000;
         IF @lockResult < 0
         BEGIN
            ROLLBACK TRAN;
            THROW 50001, N'Failed to acquire SQL Server transaction serialization lock.', 1;
         END;

         DELETE FROM {HoldersTable}
         WHERE ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key AND ExpiresAtTicks <= @now;

         DECLARE @holderMode TINYINT = 0;
         DECLARE @ownerId NVARCHAR(128) = N'';
         DECLARE @acquiredTicks BIGINT = 0;
         DECLARE @found BIT = 0;

         SELECT @found = 1, @holderMode = Mode, @ownerId = OwnerId, @acquiredTicks = AcquiredAtTicks
         FROM {HoldersTable}
         WHERE ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key
            AND LeaseId = @leaseId AND FencingToken = @token;

         IF @found = 0
         BEGIN
            COMMIT TRAN;
            SELECT 0 AS Status, N'' AS OwnerId, CAST(0 AS BIGINT) AS AcquiredAtTicks, CAST(0 AS BIGINT) AS NewToken;
         END
         ELSE IF @holderMode <> 1
         BEGIN
            COMMIT TRAN;
            SELECT 1 AS Status, @ownerId AS OwnerId, @acquiredTicks AS AcquiredAtTicks, CAST(0 AS BIGINT) AS NewToken;
         END
         ELSE
         BEGIN
            DECLARE @newToken BIGINT;

            UPDATE {FencesTable}
            SET @newToken = LastFencingToken = LastFencingToken + 1
            WHERE ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key;

            UPDATE {HoldersTable}
            SET Mode = 2, FencingToken = @newToken, ExpiresAtTicks = @newExpires, MaxConcurrency = 1
            WHERE ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key
               AND LeaseId = @leaseId AND FencingToken = @token;

            COMMIT TRAN;
            SELECT 3 AS Status, @ownerId AS OwnerId, @acquiredTicks AS AcquiredAtTicks, @newToken AS NewToken;
         END;
         """;

      RenewSql = $"""
         UPDATE {HoldersTable}
         SET ExpiresAtTicks = @newExpires
         WHERE ResourceKind = @kind
            AND ResourceScope = @scope
            AND ResourceKey = @key
            AND LeaseId = @leaseId
            AND FencingToken = @token
            AND ExpiresAtTicks > @now;
         """;

      ReleaseSql = $"""
         DELETE FROM {HoldersTable}
         WHERE ResourceKind = @kind
            AND ResourceScope = @scope
            AND ResourceKey = @key
            AND LeaseId = @leaseId
            AND FencingToken = @token;
         """;

      ForceRevokeAllSql = $"""
         DELETE FROM {HoldersTable}
         WHERE ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key;
         """;

      ForceRevokeSingleSql = $"""
         DELETE FROM {HoldersTable}
         WHERE ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key AND LeaseId = @leaseId;
         """;

      RevokeByOwnerSql = $"""
         DELETE FROM {HoldersTable}
         OUTPUT DELETED.ResourceKind, DELETED.ResourceScope, DELETED.ResourceKey
         WHERE OwnerId = @ownerId;
         """;

      InspectSql = $"""
         SELECT ResourceKind, ResourceScope, ResourceKey, LeaseId, OwnerId, Mode, FencingToken, AcquiredAtTicks, ExpiresAtTicks, MaxConcurrency, Metadata
         FROM {HoldersTable}
         WHERE ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key AND ExpiresAtTicks > @now;
         """;

      ListActiveSql = $"""
         SELECT ResourceKind, ResourceScope, ResourceKey, LeaseId, OwnerId, Mode, FencingToken, AcquiredAtTicks, ExpiresAtTicks, MaxConcurrency, Metadata
         FROM {HoldersTable}
         WHERE ExpiresAtTicks > @now
            AND (@kind IS NULL OR ResourceKind = @kind);
         """;

      ListByOwnerSql = $"""
         SELECT ResourceKind, ResourceScope, ResourceKey, LeaseId, OwnerId, Mode, FencingToken, AcquiredAtTicks, ExpiresAtTicks, MaxConcurrency, Metadata
         FROM {HoldersTable}
         WHERE OwnerId = @ownerId AND ExpiresAtTicks > @now;
         """;

      PurgeExpiredSql = $"DELETE FROM {HoldersTable} WHERE ExpiresAtTicks <= @now;";
   }

   /// <summary>Gets the validated schema name.</summary>
   public string SchemaName { get; }

   /// <summary>Gets the validated table prefix.</summary>
   public string TablePrefix { get; }

   /// <summary>Gets the bracket-quoted fences table identifier.</summary>
   public string FencesTable { get; }

   /// <summary>Gets the bracket-quoted holders table identifier.</summary>
   public string HoldersTable { get; }

   /// <summary>Gets the schema creation DDL batch.</summary>
   public string CreateSchemaSql { get; }

   /// <summary>Gets the single-roundtrip atomic acquisition batch statement.</summary>
   public string TryAcquireBatchSql { get; }

   /// <summary>Gets the single-roundtrip atomic read-to-exclusive upgrade batch statement.</summary>
   public string UpgradeBatchSql { get; }

   /// <summary>Gets the single-roundtrip atomic exclusive-to-read downgrade batch statement.</summary>
   public string DowngradeBatchSql { get; }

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

   /// <summary>Gets the inspect statement.</summary>
   public string InspectSql { get; }

   /// <summary>Gets the active listing statement.</summary>
   public string ListActiveSql { get; }

   /// <summary>Gets the active listing by owner statement.</summary>
   public string ListByOwnerSql { get; }

   /// <summary>Gets the global expired-entry purge statement.</summary>
   public string PurgeExpiredSql { get; }

   internal static void ValidateIdentifier(string identifier, string paramName)
   {
      if (string.IsNullOrWhiteSpace(identifier) || identifier.Length > 48)
      {
         throw new ArgumentException("SQL Server identifier must be 1 to 48 characters.", paramName);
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
            throw new ArgumentException($"SQL Server identifier '{identifier}' contains invalid character '{ch}'.", paramName);
         }
      }
   }
}
