// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#nullable enable
namespace DurableTask.SqlServer.Tests.Integration
{
    using System;
    using System.Buffers.Binary;
    using System.Collections.Generic;
    using System.Data;
    using System.Linq;
    using System.Reflection;
    using System.Security.Cryptography;
    using System.Threading.Tasks;
    using DurableTask.Core;
    using DurableTask.SqlServer.Tests.Logging;
    using DurableTask.SqlServer.Tests.Utils;
    using Microsoft.Data.SqlClient;
    using Microsoft.Data.SqlClient.Server;
    using Microsoft.Extensions.Logging;
    using Microsoft.SqlServer.Management.Common;
    using Microsoft.SqlServer.Management.Smo;
    using SemVersion;
    using Xunit;
    using Xunit.Abstractions;

    [Collection("Integration")]
    public class DatabaseManagement
    {
        readonly TestLogProvider logProvider;
        readonly ITestOutputHelper output;

        public DatabaseManagement(ITestOutputHelper output)
        {
            this.logProvider = new TestLogProvider(output);
            this.output = output;
        }

        /// <summary>
        /// BOM check for all expected schema script files. This test should
        /// fail if scripts are added or removed unintentionally.
        /// </summary>
        [Fact]
        public void CanEnumerateEmbeddedSqlScripts()
        {
            // Starting in 1.0.0, elements can be added but must NEVER be removed!
            var expectedScriptFiles = new HashSet<string>
            {
                "drop-schema.sql",
                "schema-1.0.0.sql",
                "schema-1.2.0.sql",
                "schema-1.6.0.sql",
                "schema-1.9.1.sql",
                "logic.sql",
                "permissions.sql",
            };

            // The actual prefix value may change if the project structure changes.
            Assembly productAssembly = typeof(SqlOrchestrationService).Assembly;
            string prefix = $"{productAssembly.GetName().Name}.Scripts.";

            // Consider only the non-prefixed part of the file name (should match the source code name)
            string[] actualScriptFiles = productAssembly
                .GetManifestResourceNames()
                .Where(name => name.EndsWith(".sql"))
                .Select(path => path.Replace(prefix, string.Empty))
                .ToArray();

            Assert.Equal(expectedScriptFiles.Count, actualScriptFiles.Length);
            foreach (string actual in actualScriptFiles)
            {
                Assert.Contains(actual, expectedScriptFiles);
            }
        }

        /// <summary>
        /// Verifies that the schema can be created the first time correctly,
        /// that the CreateItNotExist API doesn't attempt to create it again,
        /// and then that the schema can be subsequently deleted.
        /// </summary>
        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task CanCreateAndDropSchema(bool isDatabaseMissing)
        {
            using TestDatabase testDb = this.CreateTestDb(!isDatabaseMissing);
            IOrchestrationService service = this.CreateServiceWithTestDb(testDb);

            // Create the DB schema for the first time
            await service.CreateAsync(recreateInstanceStore: true);

            LogAssert.NoWarningsOrErrors(this.logProvider);
            LogAssert
                .For(this.logProvider)
                .Expect(
                    LogAssert.CheckedDatabase())
                .ExpectIf(
                    isDatabaseMissing,
                    LogAssert.CommandCompleted($"CREATE DATABASE [{testDb.Name}]"),
                    LogAssert.CreatedDatabase(testDb.Name))
                .Expect(
                    LogAssert.AcquiredAppLock(),
                    LogAssert.ExecutedSqlScript("drop-schema.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.0.0.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.2.0.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.6.0.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.9.1.sql"),
                    LogAssert.ExecutedSqlScript("logic.sql"),
                    LogAssert.ExecutedSqlScript("permissions.sql"),
                    LogAssert.SprocCompleted("dt._UpdateVersion"))
                .EndOfLog();

            await this.ValidateDatabaseSchemaAsync(testDb);

            // Create the DB schema again - should be a no-op since it already exists
            this.logProvider.Clear();
            await service.CreateIfNotExistsAsync();
            await this.ValidateDatabaseSchemaAsync(testDb);

            // The subsequent execution should run exactly one sproc and no scripts.
            // It's important to verify this to ensure the overhead of CreateIfNotExistsAsync is very small.
            LogAssert.NoWarningsOrErrors(this.logProvider);
            LogAssert.Sequence(
                this.logProvider,
                LogAssert.CheckedDatabase(),
                LogAssert.AcquiredAppLock(),
                LogAssert.SprocCompleted("dt._GetVersions"));

            // Delete the database and validate
            this.logProvider.Clear();
            await service.DeleteAsync();
            LogAssert.NoWarningsOrErrors(this.logProvider);
            LogAssert.Sequence(
                this.logProvider,
                LogAssert.AcquiredAppLock(),
                LogAssert.ExecutedSqlScript("drop-schema.sql"));

            // The previous schema validation ensures all objects are in the "dt" schema.
            // We know that all objects were successfully removed if the "dt" no longer exists.
            Assert.DoesNotContain("dt", testDb.GetSchemas());
        }
        
        /// <summary>
        /// Verifies that the schema can be created and dropped correctly when using
        /// a case-sensitive database collation (SQL_Latin1_General_CP1_CS_AS).
        /// This helps prevent case-sensitivity regressions (see issue #111).
        /// </summary>
        [Fact]
        public async Task CanCreateAndDropSchemaWithCaseSensitiveCollation()
        {
            using TestDatabase testDb = this.CreateTestDb(
                initializeDatabase: true,
                collation: "SQL_Latin1_General_CP1_CS_AS");
            IOrchestrationService service = this.CreateServiceWithTestDb(testDb);

            // Create the DB schema for the first time
            await service.CreateAsync(recreateInstanceStore: true);

            LogAssert.NoWarningsOrErrors(this.logProvider);
            LogAssert
                .For(this.logProvider)
                .Expect(
                    LogAssert.CheckedDatabase())
                .Expect(
                    LogAssert.AcquiredAppLock(),
                    LogAssert.ExecutedSqlScript("drop-schema.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.0.0.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.2.0.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.6.0.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.9.1.sql"),
                    LogAssert.ExecutedSqlScript("logic.sql"),
                    LogAssert.ExecutedSqlScript("permissions.sql"),
                    LogAssert.SprocCompleted("dt._UpdateVersion"))
                .EndOfLog();

            await this.ValidateDatabaseSchemaAsync(testDb);

            // Create the DB schema again - should be a no-op since it already exists
            this.logProvider.Clear();
            await service.CreateIfNotExistsAsync();
            await this.ValidateDatabaseSchemaAsync(testDb);

            LogAssert.NoWarningsOrErrors(this.logProvider);
            LogAssert.Sequence(
                this.logProvider,
                LogAssert.CheckedDatabase(),
                LogAssert.AcquiredAppLock(),
                LogAssert.SprocCompleted("dt._GetVersions"));

            // Delete the database and validate
            this.logProvider.Clear();
            await service.DeleteAsync();
            LogAssert.NoWarningsOrErrors(this.logProvider);
            LogAssert.Sequence(
                this.logProvider,
                LogAssert.AcquiredAppLock(),
                LogAssert.ExecutedSqlScript("drop-schema.sql"));

            Assert.DoesNotContain("dt", testDb.GetSchemas());
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task CanCreateAndDropSchemaWithCustomSchemaName(bool isDatabaseMissing)
        {
            using TestDatabase testDb = this.CreateTestDb(!isDatabaseMissing);
            string schemaName = "testSchemaName";
            IOrchestrationService service = this.CreateServiceWithTestDb(testDb,schemaName);

            await service.CreateAsync(recreateInstanceStore: true);
            
            LogAssert.NoWarningsOrErrors(this.logProvider);
            LogAssert
                .For(this.logProvider)
                .Expect(
                    LogAssert.CheckedDatabase())
                .ExpectIf(
                    isDatabaseMissing,
                    LogAssert.CommandCompleted($"CREATE DATABASE [{testDb.Name}]"),
                    LogAssert.CreatedDatabase(testDb.Name))
                .Expect(
                    LogAssert.AcquiredAppLock(),
                    LogAssert.ExecutedSqlScript("drop-schema.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.0.0.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.2.0.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.6.0.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.9.1.sql"),
                    LogAssert.ExecutedSqlScript("logic.sql"),
                    LogAssert.ExecutedSqlScript("permissions.sql"),
                    LogAssert.SprocCompleted($"{schemaName}._UpdateVersion"))
                .EndOfLog();

            await this.ValidateDatabaseSchemaAsync(testDb, schemaName);
            
            this.logProvider.Clear();
            await service.CreateIfNotExistsAsync();
            await this.ValidateDatabaseSchemaAsync(testDb, schemaName);
            
            LogAssert.NoWarningsOrErrors(this.logProvider);
            LogAssert.Sequence(
                this.logProvider,
                LogAssert.CheckedDatabase(),
                LogAssert.AcquiredAppLock(),
                LogAssert.SprocCompleted($"{schemaName}._GetVersions"));
            
            this.logProvider.Clear();
            await service.DeleteAsync();
            LogAssert.NoWarningsOrErrors(this.logProvider);
            LogAssert.Sequence(
                this.logProvider,
                LogAssert.AcquiredAppLock(),
                LogAssert.ExecutedSqlScript("drop-schema.sql"));
            
            Assert.DoesNotContain($"{schemaName}", testDb.GetSchemas());
            Assert.DoesNotContain("dt", testDb.GetSchemas());

        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task CanCreateAndDropMultipleSchemas(bool isDatabaseMissing)
        {
            using TestDatabase testDb = this.CreateTestDb(!isDatabaseMissing);
            const string firstTestSchemaName = "firstTestSchemaName";
            const string secondTestSchemaName = "secondTestSchemaName";
            IOrchestrationService firstService = this.CreateServiceWithTestDb(testDb, firstTestSchemaName);
            IOrchestrationService secondService = this.CreateServiceWithTestDb(testDb, secondTestSchemaName);
            
            await firstService.CreateAsync(recreateInstanceStore: true);

            await this.ValidateDatabaseSchemaAsync(testDb, firstTestSchemaName);

            await secondService.CreateAsync(recreateInstanceStore: true);
            
            LogAssert.NoWarningsOrErrors(this.logProvider);
            LogAssert
                .For(this.logProvider)
                .Expect(
                    LogAssert.CheckedDatabase())
                .ExpectIf(
                    isDatabaseMissing,
                    LogAssert.CommandCompleted($"CREATE DATABASE [{testDb.Name}]"),
                    LogAssert.CreatedDatabase(testDb.Name))
                .Expect(
                    LogAssert.AcquiredAppLock(),
                    LogAssert.ExecutedSqlScript("drop-schema.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.0.0.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.2.0.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.6.0.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.9.1.sql"),
                    LogAssert.ExecutedSqlScript("logic.sql"),
                    LogAssert.ExecutedSqlScript("permissions.sql"),
                    LogAssert.SprocCompleted($"{firstTestSchemaName}._UpdateVersion"))
                .Expect(
                    LogAssert.CheckedDatabase())
                .Expect(
                    LogAssert.AcquiredAppLock(),
                    LogAssert.ExecutedSqlScript("drop-schema.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.0.0.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.2.0.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.6.0.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.9.1.sql"),
                    LogAssert.ExecutedSqlScript("logic.sql"),
                    LogAssert.ExecutedSqlScript("permissions.sql"),
                    LogAssert.SprocCompleted($"{secondTestSchemaName}._UpdateVersion"))
                .EndOfLog();

            await this.ValidateDatabaseSchemaAsync(testDb, secondTestSchemaName);
            
            this.logProvider.Clear();
            await firstService.CreateIfNotExistsAsync();
            await this.ValidateDatabaseSchemaAsync(testDb, firstTestSchemaName);
            
            LogAssert.NoWarningsOrErrors(this.logProvider);
            LogAssert.Sequence(
                this.logProvider,
                LogAssert.CheckedDatabase(),
                LogAssert.AcquiredAppLock(),
                LogAssert.SprocCompleted($"{firstTestSchemaName}._GetVersions"));

            this.logProvider.Clear();
            await secondService.CreateIfNotExistsAsync();
            await this.ValidateDatabaseSchemaAsync(testDb, secondTestSchemaName);

            LogAssert.NoWarningsOrErrors(this.logProvider);
            LogAssert.Sequence(
                this.logProvider,
                LogAssert.CheckedDatabase(),
                LogAssert.AcquiredAppLock(),
                LogAssert.SprocCompleted($"{secondTestSchemaName}._GetVersions"));

            Assert.Contains($"{firstTestSchemaName}", testDb.GetSchemas());
            Assert.Contains($"{secondTestSchemaName}", testDb.GetSchemas());
            
            this.logProvider.Clear();
            await firstService.DeleteAsync();
            LogAssert.NoWarningsOrErrors(this.logProvider);
            LogAssert.Sequence(
                this.logProvider,
                LogAssert.AcquiredAppLock(),
                LogAssert.ExecutedSqlScript("drop-schema.sql"));
            
            Assert.DoesNotContain($"{firstTestSchemaName}",testDb.GetSchemas());
            Assert.Contains($"{secondTestSchemaName}", testDb.GetSchemas());
            
            this.logProvider.Clear();
            await secondService.DeleteAsync();
            LogAssert.NoWarningsOrErrors(this.logProvider);
            LogAssert.Sequence(
                this.logProvider,
                LogAssert.AcquiredAppLock(),
                LogAssert.ExecutedSqlScript("drop-schema.sql"));
            
            Assert.DoesNotContain($"{secondTestSchemaName}",testDb.GetSchemas());
        }

        /// <summary>
        /// Verifies that the CreateIfNotExistsAsync API can correctly initialize the
        /// DB schema. The previous test covered CreateAsync from scratch. This one covers
        /// CreateIfNotExistsAsync from scratch.
        /// </summary>
        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task CanCreateIfNotExists(bool isDatabaseMissing)
        {
            using TestDatabase testDb = this.CreateTestDb(!isDatabaseMissing);
            IOrchestrationService service = this.CreateServiceWithTestDb(testDb);

            await service.CreateIfNotExistsAsync();

            LogAssert.NoWarningsOrErrors(this.logProvider);
            LogAssert
                .For(this.logProvider)
                .Expect(
                    LogAssert.CheckedDatabase())
                .ExpectIf(
                    isDatabaseMissing,
                    LogAssert.CommandCompleted($"CREATE DATABASE [{testDb.Name}]"),
                    LogAssert.CreatedDatabase(testDb.Name))
                .Expect(
                    LogAssert.AcquiredAppLock(),
                    LogAssert.SprocCompleted("dt._GetVersions"),
                    LogAssert.ExecutedSqlScript("schema-1.0.0.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.2.0.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.6.0.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.9.1.sql"),
                    LogAssert.ExecutedSqlScript("logic.sql"),
                    LogAssert.ExecutedSqlScript("permissions.sql"),
                    LogAssert.SprocCompleted("dt._UpdateVersion"))
                .EndOfLog();

            await this.ValidateDatabaseSchemaAsync(testDb);
        }

        /// <summary>
        /// Verifies that CreateIfNotExistsAsync is thread-safe.
        /// </summary>
        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task SchemaCreationIsSerializedAndIdempotent(bool isDatabaseMissing)
        {
            using TestDatabase testDb = this.CreateTestDb(!isDatabaseMissing);
            IOrchestrationService service = this.CreateServiceWithTestDb(testDb);

            // Simulate 4 workers starting up concurrently and trying to initialize
            // the same database schema. It should just work with predictable output.
            await Enumerable.Range(0, 4).ParallelForEachAsync(4, i => service.CreateIfNotExistsAsync());

            await this.ValidateDatabaseSchemaAsync(testDb);

            // Operations are expected to be serialized, making the log output deterministic.
            LogAssert
                .For(this.logProvider)
                .Expect(
                    // At least 1 worker will check the database first
                    LogAssert.CheckedDatabase())
                .Contains(
                    // The other 3 workers will check in some non-deterministic order
                    LogAssert.CheckedDatabase(),
                    LogAssert.CheckedDatabase(),
                    LogAssert.CheckedDatabase())
                .ContainsIf(
                    // One worker may obtain the lock after another worker created the database.
                    isDatabaseMissing,
                    LogAssert.CommandCompleted($"CREATE DATABASE [{testDb.Name}]"),
                    LogAssert.CreatedDatabase(testDb.Name))
                .OptionallyContainsIf(
                    // Anywhere from 0 to 3 of the workers may end up attempting to create the database.
                    isDatabaseMissing,
                    LogAssert.CommandCompleted($"CREATE DATABASE [{testDb.Name}]"),
                    LogAssert.CommandCompleted($"CREATE DATABASE [{testDb.Name}]"),
                    LogAssert.CommandCompleted($"CREATE DATABASE [{testDb.Name}]"))
                .Expect(
                    // 1st
                    LogAssert.AcquiredAppLock(statusCode: 0),
                    LogAssert.SprocCompleted("dt._GetVersions"),
                    LogAssert.ExecutedSqlScript("schema-1.0.0.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.2.0.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.6.0.sql"),
                    LogAssert.ExecutedSqlScript("schema-1.9.1.sql"),
                    LogAssert.ExecutedSqlScript("logic.sql"),
                    LogAssert.ExecutedSqlScript("permissions.sql"),
                    LogAssert.SprocCompleted("dt._UpdateVersion"),
                    // 2nd
                    LogAssert.AcquiredAppLock(),
                    LogAssert.SprocCompleted("dt._GetVersions"),
                    // 3rd
                    LogAssert.AcquiredAppLock(),
                    LogAssert.SprocCompleted("dt._GetVersions"),
                    // 4th
                    LogAssert.AcquiredAppLock(),
                    LogAssert.SprocCompleted("dt._GetVersions"))
                .EndOfLog();
        }

        /// <summary>
        /// Verifies that the schema-1.6.0 migration correctly adds the Tags column
        /// to the Instances and NewTasks tables. Without the correctly named schema file,
        /// existing databases would not be upgraded and the @Tags parameter would be unrecognized.
        /// </summary>
        [Fact]
        public async Task SchemaUpgradeAddsTagsColumn()
        {
            using TestDatabase testDb = this.CreateTestDb();
            IOrchestrationService service = this.CreateServiceWithTestDb(testDb);

            // Create the full schema from scratch
            await service.CreateAsync(recreateInstanceStore: true);

            // Verify the Tags column exists on the Instances table
            IEnumerable<string> instanceColumns = testDb.GetColumns("Instances");
            Assert.Contains("Tags", instanceColumns);

            // Verify the Tags column exists on the NewTasks table
            IEnumerable<string> taskColumns = testDb.GetColumns("NewTasks");
            Assert.Contains("Tags", taskColumns);
        }

        [Theory]
        [InlineData("SQL_Latin1_General_CP1_CI_AS")]
        [InlineData("Latin1_General_100_BIN2_UTF8")]
        public async Task NewTaskHubUsersHaveIndependentKeys(string collation)
        {
            // 1. Install the schema after creating a user. Only dbo should keep its name as the hub.
            using TestDatabase testDb = this.CreateTestDb(collation: collation);
            IOrchestrationService service = this.CreateServiceWithTestDb(testDb);
            await SharedTestHelpers.ExecuteSqlAsync(this.output, "CREATE USER [BeforeInstall] WITHOUT LOGIN", testDb.ConnectionString);
            await service.CreateIfNotExistsAsync();

            var connection = new SqlConnectionStringBuilder(testDb.ConnectionString) { ApplicationName = "ConfiguredHub" };
            Task<object> Sql(string sql) => SharedTestHelpers.ExecuteSqlAsync(this.output, sql, connection.ConnectionString);
            Assert.Equal("dbo", await Sql("SELECT dt.CurrentTaskHub()"));
            await Sql("ALTER ROLE dt_runtime ADD MEMBER [BeforeInstall]");
            string originalKey = (string)await Sql("EXECUTE AS USER = 'BeforeInstall'; SELECT dt.CurrentTaskHub(); REVERT");
            Assert.Matches("^BeforeInstall__[0-9A-F]{32}$", originalKey);
            await Sql("DENY VIEW DEFINITION TO [BeforeInstall]");
            Assert.Equal(originalKey, await Sql("EXECUTE AS USER = 'BeforeInstall'; SELECT dt.CurrentTaskHub(); REVERT"));

            // 2. Start the same instance ID for users whose names could collide under the old naming rules.
            var keys = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            bool utf8 = collation.EndsWith("_UTF8", StringComparison.Ordinal);
            string longPrefix = utf8 ? new string('\u754c', 5) : new string('?', 16);
            (string Name, string Prefix)[] users =
            {
                ("\u5de5\u4e00", utf8 ? "\u5de5\u4e00" : "??"),
                ("\u5de5\u4e8c", utf8 ? "\u5de5\u4e8c" : "??"),
                (new string('\u754c', 85) + "A", longPrefix),
                (new string('\u754c', 85) + "B", longPrefix),
            };
            foreach ((string name, string prefix) in users)
            {
                await Sql($"CREATE USER [{name}] WITHOUT LOGIN; ALTER ROLE dt_runtime ADD MEMBER [{name}]");
                string key = (string)await Sql($"EXECUTE AS USER = N'{name}'; SELECT dt.CurrentTaskHub(); REVERT");
                Assert.True(keys.Add(key));
                Assert.StartsWith(prefix + "__", key);
                Assert.Matches("^[0-9A-F]{32}$", key[(prefix.Length + 2)..]);
                await Sql($"EXECUTE AS USER = N'{name}'; EXEC dt.CreateInstance @Name = 'Job', @InstanceID = 'same-local-id'; REVERT");
            }

            // 3. Check that each user's instance and queued event landed in a separate hub.
            Assert.Equal(users.Length, await Sql("SELECT COUNT(DISTINCT TaskHub) FROM dt.Instances"));
            Assert.Equal(users.Length, await Sql("SELECT COUNT(DISTINCT TaskHub) FROM dt.NewEvents"));

            // 4. A rename changes the prefix, not the suffix. Pending work stays under the old key.
            await Sql(@"EXECUTE AS USER = 'BeforeInstall'; EXEC dt.CreateInstance @Name = 'Job', @InstanceID = 'before-rename'; REVERT;
                ALTER USER [BeforeInstall] WITH NAME = [AfterRename]");
            Assert.Equal(string.Concat("AfterRename", originalKey.AsSpan("BeforeInstall".Length)),
                await Sql("EXECUTE AS USER = 'AfterRename'; SELECT dt.CurrentTaskHub(); REVERT"));
            Assert.Equal(originalKey, await Sql("SELECT TaskHub FROM dt.Instances WHERE InstanceID = 'before-rename'"));

            // 5. A different account reusing the original name must not pick up that pending job.
            await Sql(@"DROP USER [AfterRename]; CREATE USER [BeforeInstall] WITHOUT LOGIN;
                ALTER ROLE dt_runtime ADD MEMBER [BeforeInstall]");
            string replacementKey = (string)await Sql("EXECUTE AS USER = 'BeforeInstall'; SELECT dt.CurrentTaskHub(); REVERT");
            Assert.StartsWith("BeforeInstall__", replacementKey);
            Assert.NotEqual(originalKey, replacementKey);
            Assert.Null(await Sql("EXECUTE AS USER = 'BeforeInstall'; EXEC dt.QuerySingleOrchestration @InstanceID = 'before-rename'; REVERT"));

            // 6. Switch to application-name mode. The configured hub should still be used.
            await Sql("EXEC dt.SetGlobalSetting @Name = 'TaskHubMode', @Value = 0");
            Assert.Equal("ConfiguredHub", await Sql("SELECT dt.CurrentTaskHub()"));
        }

        [Theory]
        [InlineData("G")] // Windows group
        [InlineData("X")] // Microsoft Entra group
        public async Task TaskHubUpgradePreservesExistingAssignmentsAndWork(string groupType)
        {
            using TestDatabase testDb = this.CreateTestDb(collation: "SQL_Latin1_General_CP1_CI_AS");
            IOrchestrationService service = this.CreateServiceWithTestDb(testDb, "custom");
            await service.CreateIfNotExistsAsync();
            Task<object> Sql(string sql) => SharedTestHelpers.ExecuteSqlAsync(this.output, sql, testDb.ConnectionString);

            // 1. Set up old hub assignments, including a shared key and a hub with only a queued event.
            string longName = new('L', 72);
            const string ExistingUser1 = "\u6d77";
            const string ExistingUser2 = "\u5c71";
            await Sql($@"DELETE FROM custom.GlobalSettings WHERE Name LIKE 'TaskHubIdentity:%';
                DELETE FROM custom.Versions;
                INSERT INTO custom.Versions (SemanticVersion) VALUES ('1.9.0');
                CREATE ROLE [PreCutoffGroup];
                CREATE USER [Billing] WITHOUT LOGIN;
                CREATE USER [{longName}] WITHOUT LOGIN;
                CREATE USER [{ExistingUser1}] WITHOUT LOGIN;
                CREATE USER [{ExistingUser2}] WITHOUT LOGIN;
                ALTER ROLE custom_runtime ADD MEMBER [Billing];
                ALTER ROLE custom_runtime ADD MEMBER [{longName}];
                ALTER ROLE custom_runtime ADD MEMBER [{ExistingUser1}];
                ALTER ROLE custom_runtime ADD MEMBER [{ExistingUser2}];
                INSERT INTO custom.Instances (TaskHub, InstanceID, Name, RuntimeStatus)
                    VALUES ('Billing', 'pending', 'Job', 'Pending'), ('Shared', 'shared', 'Job', 'Pending');
                INSERT INTO custom.History (TaskHub, InstanceID, ExecutionID, SequenceNumber, EventType)
                    VALUES ('HistoryOnly', 'history', 'exec', 0, 'ExecutionStarted'), ('Shared', 'shared', 'exec', 0, 'ExecutionStarted');
                INSERT INTO custom.NewEvents (TaskHub, InstanceID, EventType)
                    VALUES ('RetiredHub', 'queue-only', 'EventRaised'), ('Shared', 'shared', 'EventRaised');
                INSERT INTO custom.NewTasks (TaskHub, InstanceID, TaskID)
                    VALUES ('TaskOnly', 'task', 0), ('Shared', 'shared', 0);
                INSERT INTO custom.Payloads (TaskHub, InstanceID, PayloadID)
                    VALUES ('', 'empty-name', NEWID()), ('PayloadOnly', 'first', NEWID()),
                        ('PayloadOnly', 'second', NEWID()), ('Shared', 'shared', NEWID())");
            string oldLongKey = (string)await Sql($"SELECT REPLICATE('L', 16) + '__' + CONVERT(varchar(32), HASHBYTES('MD5', '{longName}'), 2)");

            // 2. Record the cutoff as an upgrader that can't list all users or read work rows directly.
            await Sql(@"CREATE USER [SchemaUpgrader] WITHOUT LOGIN;
                GRANT ALTER, EXECUTE ON SCHEMA::custom TO [SchemaUpgrader]");
            Assert.Equal(0, await Sql(@"EXECUTE AS USER = 'SchemaUpgrader';
                SELECT COUNT(*) FROM sys.database_principals WHERE name = 'Billing'; REVERT"));
            await Sql("EXECUTE AS USER = 'SchemaUpgrader'; EXEC custom._UpdateVersion '1.9.0'; REVERT");
            Assert.Equal(",Billing,HistoryOnly,PayloadOnly,RetiredHub,Shared,TaskOnly", await Sql(@"
                SELECT STRING_AGG(SUBSTRING(Name, LEN('TaskHubIdentity:LegacyGroup:') + 1, 50), ',') WITHIN GROUP (ORDER BY Name)
                FROM custom.GlobalSettings WHERE Name LIKE 'TaskHubIdentity:LegacyGroup:%'"));

            // 3. Add Shipping after the cutoff. Running setup again must not make it a legacy user.
            await Sql("CREATE USER [Shipping] WITHOUT LOGIN; ALTER ROLE custom_runtime ADD MEMBER [Shipping]");
            await service.CreateIfNotExistsAsync();

            // 4. Existing users keep their old hubs, even the shared one, and queued work stays put.
            Assert.Equal("Billing", await Sql("EXECUTE AS USER = 'Billing'; SELECT custom.CurrentTaskHub(); REVERT"));
            Assert.Equal(oldLongKey, await Sql($"EXECUTE AS USER = '{longName}'; SELECT custom.CurrentTaskHub(); REVERT"));
            string sharedKey = (string)await Sql($"SELECT CONVERT(varchar(50), N'{ExistingUser1}')");
            Assert.Equal(sharedKey, await Sql($"EXECUTE AS USER = N'{ExistingUser1}'; SELECT custom.CurrentTaskHub(); REVERT"));
            Assert.Equal(sharedKey, await Sql($"EXECUTE AS USER = N'{ExistingUser2}'; SELECT custom.CurrentTaskHub(); REVERT"));
            Assert.Equal("Billing", await Sql("SELECT TaskHub FROM custom.Instances WHERE InstanceID = 'pending'"));
            Assert.Equal("RetiredHub", await Sql("SELECT TaskHub FROM custom.NewEvents WHERE InstanceID = 'queue-only'"));

            // 5. Shipping's hub label uses its name; the suffix identifies its account.
            string newKey = (string)await Sql("EXECUTE AS USER = 'Shipping'; SELECT custom.CurrentTaskHub(); REVERT");
            Assert.Equal(await ExpectedKeyAsync("Shipping"), newKey);
            Assert.DoesNotContain(newKey, new[] { "Billing", oldLongKey, sharedKey, "RetiredHub" });

            // 6. The settings procedure must reject changes to the cutoff.
            SqlException error = await Assert.ThrowsAsync<SqlException>(() => Sql(
                "EXEC custom.SetGlobalSetting @Name = 'TaskHubIdentity:Cutoff', @Value = NULL"));
            Assert.Equal(50000, error.Number);

            // 7. Renaming Billing keeps username-based routing; a replacement user must not inherit Billing's hub.
            await Sql("ALTER USER [Billing] WITH NAME = [Finance]");
            Assert.Equal("Finance", await Sql("EXECUTE AS USER = 'Finance'; SELECT custom.CurrentTaskHub(); REVERT"));
            await Sql("DROP USER [Finance]; CREATE USER [Billing] WITHOUT LOGIN; ALTER ROLE custom_runtime ADD MEMBER [Billing]");
            string replacementKey = (string)await Sql("EXECUTE AS USER = 'Billing'; SELECT custom.CurrentTaskHub(); REVERT");
            Assert.Equal(await ExpectedKeyAsync("Billing"), replacementKey);

            // 8. Use SQL roles to stand in for Windows and Entra groups in CI.
            await Sql(@"CREATE ROLE [PostCutoffGroup];
                CREATE USER [RetiredHub] WITHOUT LOGIN;
                ALTER ROLE custom_runtime ADD MEMBER [RetiredHub];
                ALTER ROLE [PreCutoffGroup] ADD MEMBER [RetiredHub];
                ALTER ROLE [PreCutoffGroup] ADD MEMBER [Shipping]");
            string groupPrincipals = $@"(SELECT principal_id, sid, create_date,
                CASE WHEN name IN (N'PreCutoffGroup', N'PostCutoffGroup') THEN '{groupType}' ELSE type END AS type
                FROM sys.database_principals) P";
            string definition = (string)await Sql("SELECT OBJECT_DEFINITION(OBJECT_ID(N'custom.CurrentTaskHub'))");
            await Sql(definition.Replace("custom.CurrentTaskHub()", "custom.TestGroupOnlyHub()")
                .Replace("DATABASE_PRINCIPAL_ID()", "0")
                .Replace("sys.database_principals P", groupPrincipals));
            await Sql("GRANT EXECUTE ON OBJECT::custom.TestGroupOnlyHub TO custom_runtime");

            // 9. In the old group, RetiredHub had queued work at the cutoff; Shipping did not.
            const string PopulatedHubQuery = "EXECUTE AS USER = 'RetiredHub'; SELECT custom.TestGroupOnlyHub(); REVERT";
            const string EmptyHubQuery = "EXECUTE AS USER = 'Shipping'; SELECT custom.TestGroupOnlyHub(); REVERT";
            string shippingGroupOnlyKey = await ExpectedKeyAsync("Shipping", groupOnly: true);
            Assert.Equal("RetiredHub", await Sql(PopulatedHubQuery));
            Assert.Equal(shippingGroupOnlyKey, await Sql(EmptyHubQuery));

            // 10. In a new group, both members get their own generated key, even if the old hub had work.
            await Sql(@"ALTER ROLE [PreCutoffGroup] DROP MEMBER [RetiredHub];
                ALTER ROLE [PreCutoffGroup] DROP MEMBER [Shipping];
                ALTER ROLE [PostCutoffGroup] ADD MEMBER [RetiredHub];
                ALTER ROLE [PostCutoffGroup] ADD MEMBER [Shipping]");
            Assert.Equal(await ExpectedKeyAsync("RetiredHub", groupOnly: true), await Sql(PopulatedHubQuery));
            Assert.Equal(shippingGroupOnlyKey, await Sql(EmptyHubQuery));

            async Task<string> ExpectedKeyAsync(string name, bool groupOnly = false)
            {
                using var connection = new SqlConnection(testDb.ConnectionString);
                using SqlCommand command = connection.CreateCommand();
                command.CommandText = @"SELECT principal_id, sid, CONVERT(varchar(16), name COLLATE DATABASE_DEFAULT)
                    FROM sys.database_principals WHERE name = @name";
                command.Parameters.Add("@name", SqlDbType.NVarChar, 128).Value = name;
                await connection.OpenAsync();
                using SqlDataReader reader = await command.ExecuteReaderAsync();
                Assert.True(await reader.ReadAsync());
                byte[] sid = reader.GetFieldValue<byte[]>(1);
                byte[] identity = new byte[sizeof(int) + sid.Length];
                BinaryPrimitives.WriteInt32BigEndian(identity, groupOnly ? 0 : reader.GetInt32(0));
                sid.CopyTo(identity, sizeof(int));
                return $"{reader.GetString(2)}__{Convert.ToHexString(SHA256.HashData(identity), 0, 16)}";
            }
        }

        [Theory]
        [InlineData("ALTER ROLE db_owner ADD MEMBER [Installer]", true)]
        [InlineData("GRANT VIEW DEFINITION TO [Installer]", true)]
        [InlineData("", false)]
        [InlineData("GRANT VIEW DEFINITION TO [Installer]; DENY VIEW DEFINITION ON USER::[Denied] TO [Installer]; " +
            "DENY VIEW DEFINITION ON USER::[Empty] TO [Installer]", false)]
        public async Task TaskHubUpgradeResolvesHiddenUsers(string installerPermissions, bool complete)
        {
            // 1. Set up a 1.9.0 schema with hidden users, pending work, and the installer's catalog permissions.
            using TestDatabase testDb = this.CreateTestDb();
            await this.CreateServiceWithTestDb(testDb, "custom").CreateIfNotExistsAsync();
            // An expected SQL error can end an impersonated batch before REVERT. Don't pool those connections.
            var connection = new SqlConnectionStringBuilder(testDb.ConnectionString) { Pooling = false };
            Task<object> Sql(string sql) => SharedTestHelpers.ExecuteSqlAsync(this.output, sql, connection.ConnectionString);
            Task<object> AsUser(string user, string sql) => Sql($"EXECUTE AS USER = '{user}'; {sql}; REVERT");
            const string Hub = "SELECT custom.CurrentTaskHub()";
            const string Register = "EXEC custom._UpdateVersion @RegisterTaskHubUsers = 1";

            await Sql($@"DELETE FROM custom.GlobalSettings WHERE Name LIKE 'TaskHubIdentity:%';
                DELETE FROM custom.Versions;
                INSERT INTO custom.Versions (SemanticVersion) VALUES ('1.9.0');
                CREATE USER [Installer] WITHOUT LOGIN;
                GRANT CONTROL ON SCHEMA::custom TO [Installer];
                CREATE USER [Known] WITHOUT LOGIN; ALTER ROLE custom_runtime ADD MEMBER [Known];
                CREATE USER [Denied] WITHOUT LOGIN; ALTER ROLE custom_runtime ADD MEMBER [Denied];
                CREATE USER [Empty] WITHOUT LOGIN; ALTER ROLE custom_runtime ADD MEMBER [Empty];
                DENY VIEW DEFINITION TO [Known], [Denied], [Empty];
                GRANT VIEW DEFINITION ON USER::[Known] TO [Installer];
                INSERT INTO custom.Instances (TaskHub, InstanceID, Name, RuntimeStatus)
                    VALUES ('Denied', 'pending', 'Job', 'Pending'), ('Retired', 'old-job', 'Job', 'Pending');
                {installerPermissions}");
            Assert.Equal(0, await AsUser("Denied", "SELECT COUNT(*) FROM sys.database_principals WHERE principal_id = DATABASE_PRINCIPAL_ID()"));

            // 2. Upgrade as the installer, then create a hidden user whose name matches a populated old hub.
            await AsUser("Installer", "EXEC custom._UpdateVersion '1.9.1'");
            await Sql(@"CREATE USER [Retired] WITHOUT LOGIN; ALTER ROLE custom_runtime ADD MEMBER [Retired];
                DENY VIEW DEFINITION TO [Retired]");

            // 3. Check routing before repair: Known was recorded, Empty can start work, and ambiguous assignments must wait.
            Assert.Equal("Known", await AsUser("Known", Hub));
            string emptyKey = (string)await AsUser("Empty", Hub);
            if (complete)
            {
                Assert.Equal("Empty", emptyKey);
                Assert.Equal("Denied", await AsUser("Denied", Hub));
                Assert.Matches("^Retired__[0-9A-F]{32}$", (string)await AsUser("Retired", Hub));
            }
            else
            {
                Assert.Matches("^Empty__[0-9A-F]{32}$", emptyKey);
                SqlException existing = await Assert.ThrowsAsync<SqlException>(() =>
                    AsUser("Denied", "EXEC custom.CreateInstance @Name = 'Job', @InstanceID = 'blocked'"));
                SqlException newcomer = await Assert.ThrowsAsync<SqlException>(() => AsUser("Retired", Hub));
                Assert.Contains(Register, existing.Message);
                Assert.Contains(Register, newcomer.Message);
                Assert.Equal(0, await Sql("SELECT COUNT(*) FROM custom.Instances WHERE InstanceID = 'blocked'"));

                SqlException partial = await Assert.ThrowsAsync<SqlException>(() => AsUser("Installer", Register));
                Assert.Equal(50000, partial.Number);
            }

            // 4. Start work in Empty's assigned hub, then complete registration twice as the owner.
            await AsUser("Empty", "EXEC custom.CreateInstance @Name = 'Job', @InstanceID = 'started-after-upgrade'");
            await Sql($"{Register}; {Register}");

            // 5. Verify existing users retain their work and the newcomer cannot see the retired user's job.
            Assert.Equal(emptyKey, await AsUser("Empty", Hub));
            Assert.Equal("started-after-upgrade", await AsUser("Empty", "EXEC custom.QuerySingleOrchestration 'started-after-upgrade'"));
            Assert.Equal("pending", await AsUser("Denied", "EXEC custom.QuerySingleOrchestration 'pending'"));
            await AsUser("Denied", "EXEC custom.CreateInstance @Name = 'Job', @InstanceID = 'after-registration'");
            Assert.Equal("Denied", await Sql("SELECT TaskHub FROM custom.NewEvents WHERE InstanceID = 'after-registration'"));
            Assert.Matches("^Retired__[0-9A-F]{32}$", (string)await AsUser("Retired", Hub));
            Assert.Null(await AsUser("Retired", "EXEC custom.QuerySingleOrchestration 'old-job'"));
        }

        [Fact]
        public async Task ExplicitHubMappingRestoresPendingWorkAfterUserRecreation()
        {
            // 1. Start a job under the automatically assigned hub. Both usernames have the same varchar prefix in this database.
            using TestDatabase testDb = this.CreateTestDb(collation: "SQL_Latin1_General_CP1_CI_AS");
            await this.CreateServiceWithTestDb(testDb, "custom").CreateIfNotExistsAsync();
            var connection = new SqlConnectionStringBuilder(testDb.ConnectionString) { ApplicationName = "ConfiguredHub" };
            Task<object> Sql(string sql) => SharedTestHelpers.ExecuteSqlAsync(this.output, sql, connection.ConnectionString);
            Task<object> AsUser(string user, string sql) => Sql($"EXECUTE AS USER = N'{user}'; {sql}; REVERT");
            const string AppUser = "Billing\u6d77";
            const string OtherUser = "Billing\u5c71";
            const string Hub = "SELECT custom.CurrentTaskHub()";
            const string QueryPending = "EXEC custom.QuerySingleOrchestration @InstanceID = 'pending'";
            string createAppUser = $"CREATE USER [{AppUser}] WITHOUT LOGIN; ALTER ROLE custom_runtime ADD MEMBER [{AppUser}]";
            await Sql($@"{createAppUser}; CREATE USER [{OtherUser}] WITHOUT LOGIN;
                ALTER ROLE custom_runtime ADD MEMBER [{OtherUser}]; ALTER ROLE db_datawriter ADD MEMBER [{OtherUser}]");
            string oldHub = (string)await AsUser(AppUser, Hub);
            await AsUser(AppUser, "EXEC custom.CreateInstance @Name = 'Job', @InstanceID = 'pending'");

            // 2. A recreated user gets a new hub. The owner explicitly supplies the saved key to recover the pending job.
            await Sql($"DROP USER [{AppUser}]; {createAppUser}; DENY VIEW DEFINITION TO [{AppUser}]");
            Assert.NotEqual(oldHub, await AsUser(AppUser, Hub));
            Assert.Null(await AsUser(AppUser, QueryPending));
            await Sql($"INSERT INTO custom.TaskHubMappings ([UserName], [TaskHub]) VALUES (N'{AppUser}', '{oldHub}')");
            Assert.Equal(oldHub, await AsUser(AppUser, Hub));
            Assert.Equal("pending", await AsUser(AppUser, QueryPending));
            Assert.Null(await AsUser(OtherUser, QueryPending));

            // 3. Pinning follows the database username, not its SID, and cannot be changed by runtime or data-writer permissions.
            await Sql($"DROP USER [{AppUser}]; {createAppUser}");
            Assert.Equal("pending", await AsUser(AppUser, QueryPending));
            foreach (string permission in new[] { "INSERT", "UPDATE", "DELETE" })
            {
                Assert.Equal(0, await AsUser(OtherUser, $"SELECT HAS_PERMS_BY_NAME('custom.TaskHubMappings', 'OBJECT', '{permission}')"));
            }

            // 4. Application-name mode ignores the pin. Removing the pin restores automatic routing without moving the job.
            await Sql("EXEC custom.SetGlobalSetting @Name = 'TaskHubMode', @Value = 0");
            Assert.Equal("ConfiguredHub", await AsUser(AppUser, Hub));
            await Sql($@"EXEC custom.SetGlobalSetting @Name = 'TaskHubMode', @Value = 1;
                DELETE FROM custom.TaskHubMappings WHERE [UserName] = N'{AppUser}'");
            Assert.Null(await AsUser(AppUser, QueryPending));
            Assert.Equal(oldHub, await Sql("SELECT TaskHub FROM custom.Instances WHERE InstanceID = 'pending'"));
        }

        /// <summary>
        /// Verifies that the latest schema still accepts the TVP shapes published in v1.6.0.
        /// Multiple independently deployed apps can share a schema, so an upgrade by one app
        /// must not invalidate the TVP records sent by an app that has not yet upgraded.
        /// </summary>
        [Fact]
        public async Task PublishedV1_6_0TableValuedParameterContractsRemainCompatible()
        {
            using TestDatabase testDb = this.CreateTestDb();
            IOrchestrationService service = this.CreateServiceWithTestDb(testDb);
            await service.CreateAsync(recreateInstanceStore: true);

            await using var connection = new SqlConnection(testDb.ConnectionString);
            await connection.OpenAsync();

            foreach ((string typeName, SqlMetaData[] columns) in GetPublishedV1_6_0TableValuedParameterContracts())
            {
                var record = new SqlDataRecord(columns);
                for (int ordinal = 0; ordinal < columns.Length; ordinal++)
                {
                    record.SetDBNull(ordinal);
                }

                if (typeName == "InstanceIDs")
                {
                    record.SetString(0, "compatibility-test");
                }

                await using SqlCommand command = connection.CreateCommand();
                command.CommandText = "SELECT COUNT_BIG(*) FROM @Rows";

                SqlParameter parameter = command.Parameters.Add("@Rows", SqlDbType.Structured);
                parameter.TypeName = $"dt.{typeName}";
                parameter.Value = new[] { record };

                long rowCount = (long)(await command.ExecuteScalarAsync())!;
                Assert.Equal(1, rowCount);
            }
        }

        static (string TypeName, SqlMetaData[] Columns)[] GetPublishedV1_6_0TableValuedParameterContracts()
        {
            // These shapes are a compatibility baseline, not a copy that should track logic.sql.
            // Changing them would stop this test from representing already-deployed clients.
            return new[]
            {
                ("InstanceIDs", new[]
                {
                    new SqlMetaData("InstanceID", SqlDbType.VarChar, 100),
                }),
                ("MessageIDs", new[]
                {
                    new SqlMetaData("InstanceID", SqlDbType.VarChar, 100),
                    new SqlMetaData("SequenceNumber", SqlDbType.BigInt),
                }),
                ("HistoryEvents", new[]
                {
                    new SqlMetaData("InstanceID", SqlDbType.VarChar, 100),
                    new SqlMetaData("ExecutionID", SqlDbType.VarChar, 50),
                    new SqlMetaData("SequenceNumber", SqlDbType.BigInt),
                    new SqlMetaData("EventType", SqlDbType.VarChar, 40),
                    new SqlMetaData("Name", SqlDbType.VarChar, 300),
                    new SqlMetaData("RuntimeStatus", SqlDbType.VarChar, 30),
                    new SqlMetaData("TaskID", SqlDbType.Int),
                    new SqlMetaData("Timestamp", SqlDbType.DateTime2),
                    new SqlMetaData("IsPlayed", SqlDbType.Bit),
                    new SqlMetaData("VisibleTime", SqlDbType.DateTime2),
                    new SqlMetaData("Reason", SqlDbType.VarChar, -1),
                    new SqlMetaData("PayloadText", SqlDbType.VarChar, -1),
                    new SqlMetaData("PayloadID", SqlDbType.UniqueIdentifier),
                    new SqlMetaData("ParentInstanceID", SqlDbType.VarChar, 100),
                    new SqlMetaData("Version", SqlDbType.VarChar, 100),
                    new SqlMetaData("TraceContext", SqlDbType.VarChar, 800),
                }),
                ("OrchestrationEvents", new[]
                {
                    new SqlMetaData("InstanceID", SqlDbType.VarChar, 100),
                    new SqlMetaData("ExecutionID", SqlDbType.VarChar, 50),
                    new SqlMetaData("SequenceNumber", SqlDbType.BigInt),
                    new SqlMetaData("EventType", SqlDbType.VarChar, 40),
                    new SqlMetaData("Name", SqlDbType.VarChar, 300),
                    new SqlMetaData("RuntimeStatus", SqlDbType.VarChar, 30),
                    new SqlMetaData("TaskID", SqlDbType.Int),
                    new SqlMetaData("VisibleTime", SqlDbType.DateTime2),
                    new SqlMetaData("Reason", SqlDbType.VarChar, -1),
                    new SqlMetaData("PayloadText", SqlDbType.VarChar, -1),
                    new SqlMetaData("PayloadID", SqlDbType.UniqueIdentifier),
                    new SqlMetaData("ParentInstanceID", SqlDbType.VarChar, 100),
                    new SqlMetaData("Version", SqlDbType.VarChar, 100),
                    new SqlMetaData("TraceContext", SqlDbType.VarChar, 800),
                    new SqlMetaData("Tags", SqlDbType.VarChar, 8000),
                }),
                ("TaskEvents", new[]
                {
                    new SqlMetaData("InstanceID", SqlDbType.VarChar, 100),
                    new SqlMetaData("ExecutionID", SqlDbType.VarChar, 50),
                    new SqlMetaData("Name", SqlDbType.VarChar, 300),
                    new SqlMetaData("EventType", SqlDbType.VarChar, 40),
                    new SqlMetaData("TaskID", SqlDbType.Int),
                    new SqlMetaData("VisibleTime", SqlDbType.DateTime2),
                    new SqlMetaData("LockedBy", SqlDbType.VarChar, 100),
                    new SqlMetaData("LockExpiration", SqlDbType.DateTime2),
                    new SqlMetaData("Reason", SqlDbType.VarChar, -1),
                    new SqlMetaData("PayloadText", SqlDbType.VarChar, -1),
                    new SqlMetaData("PayloadID", SqlDbType.UniqueIdentifier),
                    new SqlMetaData("Version", SqlDbType.VarChar, 100),
                    new SqlMetaData("TraceContext", SqlDbType.VarChar, 800),
                    new SqlMetaData("Tags", SqlDbType.VarChar, 8000),
                }),
            };
        }

        TestDatabase CreateTestDb(bool initializeDatabase = true, string collation = "Latin1_General_100_BIN2_UTF8")
        {
            var testDb = new TestDatabase(this.output, collation);
            if (initializeDatabase)
            {
                testDb.Create();
            }

            return testDb;
        }

        IOrchestrationService CreateServiceWithTestDb(TestDatabase testDb, string? schemaName = null)
        {
            var options = new SqlOrchestrationServiceSettings(testDb.ConnectionString, null, schemaName)
            {
                CreateDatabaseIfNotExists = true,
                LoggerFactory = LoggerFactory.Create(builder =>
                {
                    builder.SetMinimumLevel(LogLevel.Trace);
                    builder.AddProvider(this.logProvider);
                }),
            };

            return new SqlOrchestrationService(options);
        }

        async Task ValidateDatabaseSchemaAsync(TestDatabase database, string schemaName = "dt")
        {
            var expectedTableNames = new HashSet<string>(StringComparer.Ordinal)
            {
                $"{schemaName}.NewEvents",
                $"{schemaName}.NewTasks",
                $"{schemaName}.GlobalSettings",
                $"{schemaName}.History",
                $"{schemaName}.Instances",
                $"{schemaName}.Payloads",
                $"{schemaName}.TaskHubMappings",
                $"{schemaName}.Versions",
            };

            var expectedSprocNames = new HashSet<string>(StringComparer.Ordinal)
            {
                $"{schemaName}.CreateInstance",
                $"{schemaName}.GetInstanceHistory",
                $"{schemaName}.QuerySingleOrchestration",
                $"{schemaName}.RaiseEvent",
                $"{schemaName}.SetGlobalSetting",
                $"{schemaName}.TerminateInstance",
                $"{schemaName}.PurgeInstanceStateByID",
                $"{schemaName}.PurgeInstanceStateByTime",
                $"{schemaName}._AddOrchestrationEvents",
                $"{schemaName}._CheckpointOrchestration",
                $"{schemaName}._CompleteTasks",
                $"{schemaName}._DiscardEventsAndUnlockInstance",
                $"{schemaName}._FetchOrchestrationMessages",
                $"{schemaName}._GetVersions",
                $"{schemaName}._LockNextOrchestration",
                $"{schemaName}._LockNextTask",
                $"{schemaName}._QueryManyOrchestrations",
                $"{schemaName}._ReleaseOrchestrationLock",
                $"{schemaName}._RenewOrchestrationLocks",
                $"{schemaName}._RenewTaskLocks",
                $"{schemaName}._UpdateVersion",
                $"{schemaName}._RewindInstance",
                $"{schemaName}._RewindInstanceRecursive",
            };

            var expectedViewNames = new HashSet<string>(StringComparer.Ordinal)
            {
                $"{schemaName}.vHistory",
                $"{schemaName}.vInstances",
            };

            var expectedFunctionNames = new HashSet<string>(StringComparer.Ordinal)
            {
                $"{schemaName}.CurrentTaskHub",
                $"{schemaName}.GetScaleMetric",
                $"{schemaName}.GetScaleRecommendation",
            };

            // Ensure the schema exists
            Assert.Contains(schemaName, database.GetSchemas());

            // Make sure we've accounted for all expected tables
            foreach (string tableName in database.GetTables(schemaName))
            {
                Assert.Contains(tableName, expectedTableNames);
                expectedTableNames.Remove(tableName);
            }

            Assert.Empty(expectedTableNames);

            // Make sure we've accounted for all expected sprocs
            foreach (string sprocName in database.GetSprocs(schemaName))
            {
                Assert.Contains(sprocName, expectedSprocNames);
                expectedSprocNames.Remove(sprocName);
            }

            Assert.Empty(expectedSprocNames);

            // Make sure we've accounted for all expected views
            foreach (string viewName in database.GetViews(schemaName))
            {
                Assert.Contains(viewName, expectedViewNames);
                expectedViewNames.Remove(viewName);
            }

            Assert.Empty(expectedViewNames);

            // Make sure we've accounted for all expected functions
            foreach (string functionName in database.GetFunctions(schemaName))
            {
                Assert.Contains(functionName, expectedFunctionNames);
                expectedFunctionNames.Remove(functionName);
            }

            Assert.Empty(expectedFunctionNames);

            // Verify that the version recorded in the database matches the version of the extension
            // that created the schema. This tracks VersionPrefix in src/common.props automatically,
            // so no update is required here when the product version changes.
            SemanticVersion currentSchemaVersion = await SharedTestHelpers.GetCurrentSchemaVersionAsync(
                this.output,
                database.ConnectionString,
                schemaName);
            SemanticVersion expectedVersion = DTUtils.ExtensionVersion;

            // Compare the individual components rather than the whole version. The extension version
            // carries SourceLink build metadata (for example 1.8.1+<commit sha>) that isn't stored in the database.
            Assert.Equal(expectedVersion.Major, currentSchemaVersion.Major);
            Assert.Equal(expectedVersion.Minor, currentSchemaVersion.Minor);
            Assert.Equal(expectedVersion.Patch, currentSchemaVersion.Patch);
        }

        sealed class TestDatabase : IDisposable
        {
            readonly Server server;
            readonly Database testDb;
            readonly ITestOutputHelper output;
            bool created = false;

            public TestDatabase(ITestOutputHelper output, string collation = "Latin1_General_100_BIN2_UTF8")
            {
                string defaultConnectionString = SharedTestHelpers.GetDefaultConnectionString("master");
                this.server = new Server(new ServerConnection(new SqlConnection(defaultConnectionString)));
                this.testDb = new Database(this.server, $"TestDB_{DateTime.UtcNow:yyyyMMddhhmmssfffffff}")
                {
                    Collation = collation
                };

                this.ConnectionString =
                    new SqlConnectionStringBuilder(this.server.ConnectionContext.ConnectionString)
                    {
                        InitialCatalog = this.testDb.Name,
                    }
                    .ConnectionString;

                this.output = output;
            }

            public string ConnectionString { get; }

            public string Name => this.testDb.Name;

            public void Create()
            {
                this.output.WriteLine($"Creating database: {this.server.Name}/{this.Name}");
                this.testDb.Create();
                this.created = true;
            }

            public IEnumerable<string> GetSchemas()
            {
                this.testDb.Schemas.Refresh();
                foreach (Schema schema in this.testDb.Schemas)
                {
                    yield return schema.Name;
                }
            }

            public IEnumerable<string> GetTables(string schemaName = "dt")
            {
                this.testDb.Tables.Refresh();
                foreach (Table table in this.testDb.Tables)
                {
                    // e.g. "dt.History"
                    if (table.Schema == schemaName)
                    {
                        yield return $"{table.Schema}.{table.Name}";
                    }
                }
            }

            public IEnumerable<string> GetColumns(string tableName, string schemaName = "dt")
            {
                this.testDb.Tables.Refresh();
                Table? table = this.testDb.Tables[tableName, schemaName];
                if (table != null)
                {
                    foreach (Column column in table.Columns)
                    {
                        yield return column.Name;
                    }
                }
            }

            public IEnumerable<string> GetSprocs(string schemaName = "dt")
            {
                this.testDb.StoredProcedures.Refresh();
                foreach (StoredProcedure sproc in this.testDb.StoredProcedures)
                {
                    if (sproc.Schema == "sys")
                    {
                        continue;
                    }

                    // e.g. "dt.LockNextOrchestration"
                    if (sproc.Schema == schemaName)
                    {
                        yield return $"{sproc.Schema}.{sproc.Name}";
                    }
                }
            }

            public IEnumerable<string> GetViews(string schemaName = "dt")
            {
                this.testDb.Views.Refresh();
                foreach (View view in this.testDb.Views)
                {
                    if (view.Schema == "sys" || view.Schema == "INFORMATION_SCHEMA")
                    {
                        continue;
                    }
                    
                    if (view.Schema == schemaName)
                    {
                        yield return $"{view.Schema}.{view.Name}";
                    }
                }
            }

            public IEnumerable<string> GetFunctions(string schemaName = "dt")
            {
                this.testDb.UserDefinedFunctions.Refresh();
                foreach (UserDefinedFunction function in this.testDb.UserDefinedFunctions)
                {
                    if (function.Schema == "sys" || function.Schema == "INFORMATION_SCHEMA")
                    {
                        continue;
                    }

                    if (function.Schema == schemaName)
                    {
                        yield return $"{function.Schema}.{function.Name}";
                    }
                }
            }

            public void Dispose()
            {
                if (this.created)
                {
                    this.output.WriteLine($"Dropping database: {this.server.Name}/{this.Name}");
                    this.server.KillDatabase(this.Name);
                }
            }
        }
    }
}
