// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#nullable enable
namespace DurableTask.SqlServer.Tests.Integration
{
    using System;
    using System.Collections.Generic;
    using System.Data;
    using System.Linq;
    using System.Reflection;
    using System.Threading;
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

        [Fact]
        public async Task OrchestrationPickupResumesAndWrapsWithinOneCall()
        {
            using TestDatabase testDb = this.CreateTestDb();
            IOrchestrationService service = this.CreateServiceWithTestDb(testDb);
            await service.CreateAsync(recreateInstanceStore: true);

            Task<TaskOrchestrationWorkItem> Claim() =>
                service.LockNextTaskOrchestrationWorkItemAsync(TimeSpan.Zero, CancellationToken.None);

            await EnqueuePickupInstanceAsync(testDb.ConnectionString, "m");
            Assert.Equal("m", (await Claim()).InstanceId);
            await EnqueuePickupInstanceAsync(testDb.ConnectionString, "a");
            await EnqueuePickupInstanceAsync(testDb.ConnectionString, "z");
            await EnqueuePickupInstanceAsync(testDb.ConnectionString, "x", delayed: true);

            // "z" is above the previous pass end ("m"). Start the next pass at "a".
            Assert.Equal("a", (await Claim()).InstanceId);
            Assert.Equal("z", (await Claim()).InstanceId);

            // A new pass revisits earlier IDs, including instances whose lease has expired.
            await SharedTestHelpers.ExecuteSqlAsync(
                this.output,
                "UPDATE dt.Instances SET LockExpiration = DATEADD(minute, -1, SYSUTCDATETIME()) WHERE InstanceID = 'a'",
                testDb.ConnectionString);
            Assert.Equal("a", (await Claim()).InstanceId);
            Assert.Null(await Claim()); // The remaining events are leased or delayed.
        }

        [Fact]
        public async Task OrchestrationPickupServesEarlierWorkDuringIncreasingArrivals()
        {
            using TestDatabase testDb = this.CreateTestDb();
            IOrchestrationService service = this.CreateServiceWithTestDb(testDb);
            await service.CreateAsync(recreateInstanceStore: true);
            await EnqueuePickupInstanceAsync(testDb.ConnectionString, "a");

            Task<TaskOrchestrationWorkItem> Claim() =>
                service.LockNextTaskOrchestrationWorkItemAsync(TimeSpan.Zero, CancellationToken.None);
            Task MakeEarlierWorkReady() => SharedTestHelpers.ExecuteSqlAsync(this.output,
                "UPDATE dt.Instances SET LockedBy = NULL, LockExpiration = NULL WHERE InstanceID = 'a'", testDb.ConnectionString);

            Assert.Equal("a", (await Claim()).InstanceId);
            await MakeEarlierWorkReady();

            var pickups = new List<string>();
            for (int i = 0; i < 30; i++)
            {
                await EnqueuePickupInstanceAsync(testDb.ConnectionString, $"z{i:D3}");
                string id = (await Claim()).InstanceId;
                pickups.Add(id);
                if (id == "a")
                {
                    await MakeEarlierWorkReady();
                }
            }

            int firstNewPickup = pickups.FindIndex(id => id != "a");
            Assert.NotEqual(-1, firstNewPickup);
            Assert.Contains("a", pickups.Skip(firstNewPickup + 1));
        }

        static async Task EnqueuePickupInstanceAsync(string connectionString, string id, bool delayed = false)
        {
            await using var connection = new SqlConnection(connectionString);
            await connection.OpenAsync();
            await using var command = new SqlCommand("dt.CreateInstance", connection) { CommandType = CommandType.StoredProcedure };
            command.Parameters.Add("@Name", SqlDbType.VarChar, 300).Value = "PickupTest";
            command.Parameters.Add("@InstanceID", SqlDbType.VarChar, 100).Value = id;
            if (delayed)
            {
                command.Parameters.Add("@StartTime", SqlDbType.DateTime2).Value = DateTime.UtcNow.AddDays(1);
            }

            await command.ExecuteNonQueryAsync();
        }

        [Fact]
        public async Task ConcurrentPickupsCannotClaimTheSameInstanceAfterWrapping()
        {
            using TestDatabase testDb = this.CreateTestDb();
            IOrchestrationService first = this.CreateServiceWithTestDb(testDb);
            IOrchestrationService second = this.CreateServiceWithTestDb(testDb);
            await first.CreateAsync(recreateInstanceStore: true);

            await SharedTestHelpers.ExecuteSqlAsync(this.output, "EXEC dt.CreateInstance @Name='Test', @InstanceID='m'", testDb.ConnectionString);
            Assert.Equal("m", (await first.LockNextTaskOrchestrationWorkItemAsync(TimeSpan.Zero, CancellationToken.None)).InstanceId);
            await SharedTestHelpers.ExecuteSqlAsync(this.output, "EXEC dt.CreateInstance @Name='Test', @InstanceID='z'", testDb.ConnectionString);
            Assert.Equal("z", (await second.LockNextTaskOrchestrationWorkItemAsync(TimeSpan.Zero, CancellationToken.None)).InstanceId);

            await SharedTestHelpers.ExecuteSqlAsync(this.output, "EXEC dt.CreateInstance @Name='Test', @InstanceID='a'", testDb.ConnectionString);
            var claims = await Task.WhenAll(
                first.LockNextTaskOrchestrationWorkItemAsync(TimeSpan.Zero, CancellationToken.None),
                second.LockNextTaskOrchestrationWorkItemAsync(TimeSpan.Zero, CancellationToken.None));
            Assert.Equal("a", Assert.Single(claims, item => item != null).InstanceId);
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
