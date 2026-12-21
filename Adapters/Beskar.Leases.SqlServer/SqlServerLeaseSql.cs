namespace Beskar.Leases.SqlServer;

/// <summary>
/// Generates strictly validated, injection-free T-SQL DDL and single-roundtrip atomic transactional batches
/// serialized via fail-closed transaction-scoped <c>sp_getapplock</c> for <see cref="SqlServerLeaseStore"/>.
/// </summary>
public sealed class SqlServerLeaseSql
{
   internal const string ServerClockDeclarationSql = """
      DECLARE @utcNow DATETIME2(7) = SYSUTCDATETIME();
      DECLARE @nowTicks BIGINT = ISNULL(
         @now,
         CAST(621355968000000000 AS BIGINT)
         + DATEDIFF_BIG(SECOND, CAST('1970-01-01T00:00:00' AS DATETIME2(7)), @utcNow) * CAST(10000000 AS BIGINT)
         + CAST(DATEPART(NANOSECOND, @utcNow) / 100 AS BIGINT)
      );
      """;

   private const string ExpiresDeclarationSql = """
      DECLARE @expiresTicks BIGINT = CASE
         WHEN @ttlTicks >= CAST(3155378975999999999 AS BIGINT) - @nowTicks
         THEN CAST(3155378975999999999 AS BIGINT)
         ELSE @nowTicks + @ttlTicks
      END;
      """;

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
         SET NOCOUNT ON;
         SET XACT_ABORT ON;
         BEGIN TRAN;

         DECLARE @schemaLock INT;
         EXEC @schemaLock = sp_getapplock @Resource = N'bsklse_ddl:{schemaName}:{tablePrefix}', @LockMode = 'Exclusive', @LockOwner = 'Transaction', @LockTimeout = 30000;
         IF @schemaLock < 0
         BEGIN
            ROLLBACK TRAN;
            THROW 50002, N'Failed to acquire SQL Server schema initialization lock.', 1;
         END;

         IF OBJECT_ID(N'{FencesTable}', N'U') IS NULL
         BEGIN
            CREATE TABLE {FencesTable} (
               ResourceHash BINARY(32) NOT NULL,
               ResourceKind TINYINT NOT NULL,
               ResourceScope NVARCHAR(256) COLLATE Latin1_General_100_BIN2 NOT NULL,
               ResourceKey NVARCHAR(256) COLLATE Latin1_General_100_BIN2 NOT NULL,
               LastFencingToken BIGINT NOT NULL,
               CONSTRAINT [PK_{fencesName}] PRIMARY KEY CLUSTERED (ResourceHash)
            );
         END;

         IF OBJECT_ID(N'{HoldersTable}', N'U') IS NULL
         BEGIN
            CREATE TABLE {HoldersTable} (
               ResourceHash BINARY(32) NOT NULL,
               ResourceKind TINYINT NOT NULL,
               ResourceScope NVARCHAR(256) COLLATE Latin1_General_100_BIN2 NOT NULL,
               ResourceKey NVARCHAR(256) COLLATE Latin1_General_100_BIN2 NOT NULL,
               LeaseId NVARCHAR(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
               OwnerId NVARCHAR(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
               Mode TINYINT NOT NULL,
               FencingToken BIGINT NOT NULL,
               AcquiredAtTicks BIGINT NOT NULL,
               ExpiresAtTicks BIGINT NOT NULL,
               MaxConcurrency INT NOT NULL,
               Metadata NVARCHAR(1024) NULL,
               CONSTRAINT [PK_{holdersName}] PRIMARY KEY CLUSTERED (ResourceHash, LeaseId)
            );

            CREATE NONCLUSTERED INDEX [{expIdx}] ON {HoldersTable} (ExpiresAtTicks);
            CREATE NONCLUSTERED INDEX [{ownerIdx}] ON {HoldersTable} (OwnerId);
         END;

         COMMIT TRAN;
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

         {ServerClockDeclarationSql}
         {ExpiresDeclarationSql}

         IF NOT EXISTS (
            SELECT 1 FROM {FencesTable}
            WHERE ResourceHash = @resourceHash
         )
         BEGIN
            INSERT INTO {FencesTable} (ResourceHash, ResourceKind, ResourceScope, ResourceKey, LastFencingToken)
            VALUES (@resourceHash, @kind, @scope, @key, 0);
         END;

         DELETE FROM {HoldersTable}
         WHERE ResourceHash = @resourceHash AND ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key AND ExpiresAtTicks <= @nowTicks;

         DECLARE @activeCount INT = 0;
         DECLARE @activeMode TINYINT = 0;
         DECLARE @activeMax INT = @maxConc;
         DECLARE @duplicateLease INT = 0;

         SELECT @activeCount = COUNT(*),
                @activeMode = ISNULL(MIN(Mode), 0),
                @activeMax = ISNULL(MIN(MaxConcurrency), @maxConc),
                @duplicateLease = ISNULL(MAX(CASE WHEN LeaseId = @leaseId THEN 1 ELSE 0 END), 0)
         FROM {HoldersTable}
         WHERE ResourceHash = @resourceHash AND ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key;

         DECLARE @effectiveCap INT = CASE WHEN @activeMax < @maxConc THEN @activeMax ELSE @maxConc END;

         IF @duplicateLease = 0
            AND (@activeCount = 0
                 OR (@mode = 2 AND @activeMode = 2)
                 OR (@mode = 3 AND @activeMode = 3 AND @activeCount < @effectiveCap))
         BEGIN
            DECLARE @newToken BIGINT;

            UPDATE {FencesTable}
            SET @newToken = LastFencingToken = LastFencingToken + 1
            WHERE ResourceHash = @resourceHash;

            INSERT INTO {HoldersTable}
               (ResourceHash, ResourceKind, ResourceScope, ResourceKey, LeaseId, OwnerId, Mode, FencingToken, AcquiredAtTicks, ExpiresAtTicks, MaxConcurrency, Metadata)
            VALUES
               (@resourceHash, @kind, @scope, @key, @leaseId, @ownerId, @mode, @newToken, @nowTicks, @expiresTicks, @maxConc, @meta);

            COMMIT TRAN;
            SELECT CAST(1 AS BIT) AS Granted, @newToken AS FencingToken, @activeCount + 1 AS ActiveHolders, @nowTicks AS AcquiredAtTicks, @expiresTicks AS ExpiresAtTicks;
         END
         ELSE
         BEGIN
            COMMIT TRAN;
            SELECT CAST(0 AS BIT) AS Granted, CAST(0 AS BIGINT) AS FencingToken, @activeCount AS ActiveHolders, @nowTicks AS AcquiredAtTicks, @expiresTicks AS ExpiresAtTicks;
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

         {ServerClockDeclarationSql}
         {ExpiresDeclarationSql}

         DELETE FROM {HoldersTable}
         WHERE ResourceHash = @resourceHash AND ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key AND ExpiresAtTicks <= @nowTicks;

         DECLARE @totalCount INT = 0;
         DECLARE @holderMode TINYINT = 0;
         DECLARE @ownerId NVARCHAR(128) = N'';
         DECLARE @acquiredTicks BIGINT = 0;
         DECLARE @found BIT = 0;

         SELECT @totalCount = COUNT(*)
         FROM {HoldersTable}
         WHERE ResourceHash = @resourceHash AND ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key;

         SELECT @found = 1, @holderMode = Mode, @ownerId = OwnerId, @acquiredTicks = AcquiredAtTicks
         FROM {HoldersTable}
         WHERE ResourceHash = @resourceHash AND ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key
            AND LeaseId = @leaseId AND FencingToken = @token;

         IF @found = 0
         BEGIN
            COMMIT TRAN;
            SELECT 0 AS Status, N'' AS OwnerId, CAST(0 AS BIGINT) AS AcquiredAtTicks, CAST(0 AS BIGINT) AS NewToken, @expiresTicks AS ExpiresAtTicks;
         END
         ELSE IF @holderMode <> 2
         BEGIN
            COMMIT TRAN;
            SELECT 1 AS Status, @ownerId AS OwnerId, @acquiredTicks AS AcquiredAtTicks, CAST(0 AS BIGINT) AS NewToken, @expiresTicks AS ExpiresAtTicks;
         END
         ELSE IF @totalCount > 1
         BEGIN
            COMMIT TRAN;
            SELECT 2 AS Status, @ownerId AS OwnerId, @acquiredTicks AS AcquiredAtTicks, CAST(0 AS BIGINT) AS NewToken, @expiresTicks AS ExpiresAtTicks;
         END
         ELSE
         BEGIN
            DECLARE @newToken BIGINT;

            UPDATE {FencesTable}
            SET @newToken = LastFencingToken = LastFencingToken + 1
            WHERE ResourceHash = @resourceHash;

            UPDATE {HoldersTable}
            SET Mode = 1, FencingToken = @newToken, ExpiresAtTicks = @expiresTicks, MaxConcurrency = 1
            WHERE ResourceHash = @resourceHash AND ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key
               AND LeaseId = @leaseId AND FencingToken = @token;

            COMMIT TRAN;
            SELECT 3 AS Status, @ownerId AS OwnerId, @acquiredTicks AS AcquiredAtTicks, @newToken AS NewToken, @expiresTicks AS ExpiresAtTicks;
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

         {ServerClockDeclarationSql}
         {ExpiresDeclarationSql}

         DELETE FROM {HoldersTable}
         WHERE ResourceHash = @resourceHash AND ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key AND ExpiresAtTicks <= @nowTicks;

         DECLARE @holderMode TINYINT = 0;
         DECLARE @ownerId NVARCHAR(128) = N'';
         DECLARE @acquiredTicks BIGINT = 0;
         DECLARE @found BIT = 0;

         SELECT @found = 1, @holderMode = Mode, @ownerId = OwnerId, @acquiredTicks = AcquiredAtTicks
         FROM {HoldersTable}
         WHERE ResourceHash = @resourceHash AND ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key
            AND LeaseId = @leaseId AND FencingToken = @token;

         IF @found = 0
         BEGIN
            COMMIT TRAN;
            SELECT 0 AS Status, N'' AS OwnerId, CAST(0 AS BIGINT) AS AcquiredAtTicks, CAST(0 AS BIGINT) AS NewToken, @expiresTicks AS ExpiresAtTicks;
         END
         ELSE IF @holderMode <> 1
         BEGIN
            COMMIT TRAN;
            SELECT 1 AS Status, @ownerId AS OwnerId, @acquiredTicks AS AcquiredAtTicks, CAST(0 AS BIGINT) AS NewToken, @expiresTicks AS ExpiresAtTicks;
         END
         ELSE
         BEGIN
            DECLARE @newToken BIGINT;

            UPDATE {FencesTable}
            SET @newToken = LastFencingToken = LastFencingToken + 1
            WHERE ResourceHash = @resourceHash;

            UPDATE {HoldersTable}
            SET Mode = 2, FencingToken = @newToken, ExpiresAtTicks = @expiresTicks, MaxConcurrency = 1
            WHERE ResourceHash = @resourceHash AND ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key
               AND LeaseId = @leaseId AND FencingToken = @token;

            COMMIT TRAN;
            SELECT 3 AS Status, @ownerId AS OwnerId, @acquiredTicks AS AcquiredAtTicks, @newToken AS NewToken, @expiresTicks AS ExpiresAtTicks;
         END;
         """;

      RenewSql = $"""
         SET NOCOUNT ON;
         {ServerClockDeclarationSql}
         {ExpiresDeclarationSql}

         UPDATE {HoldersTable}
         SET ExpiresAtTicks = @expiresTicks
         OUTPUT INSERTED.ExpiresAtTicks
         WHERE ResourceHash = @resourceHash
            AND ResourceKind = @kind
            AND ResourceScope = @scope
            AND ResourceKey = @key
            AND LeaseId = @leaseId
            AND FencingToken = @token
            AND ExpiresAtTicks > @nowTicks;
         """;

      ReleaseSql = $"""
         {ServerClockDeclarationSql}

         DELETE FROM {HoldersTable}
         WHERE ResourceHash = @resourceHash
            AND ResourceKind = @kind
            AND ResourceScope = @scope
            AND ResourceKey = @key
            AND LeaseId = @leaseId
            AND FencingToken = @token
            AND ExpiresAtTicks > @nowTicks;
         """;

      ForceRevokeAllSql = $"""
         {ServerClockDeclarationSql}

         DELETE FROM {HoldersTable}
         WHERE ResourceHash = @resourceHash AND ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key AND ExpiresAtTicks > @nowTicks;
         """;

      ForceRevokeSingleSql = $"""
         {ServerClockDeclarationSql}

         DELETE FROM {HoldersTable}
         WHERE ResourceHash = @resourceHash AND ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key AND LeaseId = @leaseId AND ExpiresAtTicks > @nowTicks;
         """;

      RevokeByOwnerSql = $"""
         SET NOCOUNT ON;
         {ServerClockDeclarationSql}

         DELETE FROM {HoldersTable}
         OUTPUT DELETED.ResourceKind, DELETED.ResourceScope, DELETED.ResourceKey
         WHERE OwnerId = @ownerId AND ExpiresAtTicks > @nowTicks;
         """;

      InspectSql = $"""
         SET NOCOUNT ON;
         {ServerClockDeclarationSql}

         SELECT ResourceKind, ResourceScope, ResourceKey, LeaseId, OwnerId, Mode, FencingToken, AcquiredAtTicks, ExpiresAtTicks, MaxConcurrency, Metadata
         FROM {HoldersTable}
         WHERE ResourceHash = @resourceHash AND ResourceKind = @kind AND ResourceScope = @scope AND ResourceKey = @key AND ExpiresAtTicks > @nowTicks;
         """;

      ListActiveSql = $"""
         SET NOCOUNT ON;
         {ServerClockDeclarationSql}

         SELECT ResourceKind, ResourceScope, ResourceKey, LeaseId, OwnerId, Mode, FencingToken, AcquiredAtTicks, ExpiresAtTicks, MaxConcurrency, Metadata
         FROM {HoldersTable}
         WHERE ExpiresAtTicks > @nowTicks
            AND (@kind IS NULL OR ResourceKind = @kind);
         """;

      ListByOwnerSql = $"""
         SET NOCOUNT ON;
         {ServerClockDeclarationSql}

         SELECT ResourceKind, ResourceScope, ResourceKey, LeaseId, OwnerId, Mode, FencingToken, AcquiredAtTicks, ExpiresAtTicks, MaxConcurrency, Metadata
         FROM {HoldersTable}
         WHERE OwnerId = @ownerId AND ExpiresAtTicks > @nowTicks;
         """;

      PurgeExpiredSql = $"""
         {ServerClockDeclarationSql}

         DELETE FROM {HoldersTable} WHERE ExpiresAtTicks <= @nowTicks;
         """;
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
