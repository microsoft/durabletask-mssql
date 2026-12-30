# Multitenancy

This article describes the multitenancy features of the Durable Task SQL backend and how to enable them.

## Overview

One of the goals for the Microsoft SQL provider for the Durable Task Framework (DTFx) is to enable [multi-tenant deployments](https://en.wikipedia.org/wiki/Multitenancy) with multiple apps sharing the same database. This is often valuable when your organization has many small apps but prefers to manage only a single backend database. When multitenancy is enabled, different apps connect to a shared database using different database login credentials and each app will only have access to its own data.

Note that there are two modes for multi-tenancy, _shared schema_ mode and _isolated schema_ mode.

?> Multitenancy in the current version of the SQL provider prevents one tenant from accessing data that belongs to another tenant. However, it doesn't provide isolation for shared resources within a database, such as memory or CPU. If this kind of strict resource isolation is required, then each tenant should instead be separated into its own database.

## Shared schema mode

Shared schema multitenancy works by isolating each app into a separate [task hub](taskhubs.md). The current task hub is determined by the credentials used to log into the database. For example, if your app connects to a Microsoft SQL database using **dbo** credentials (the default, built-in admin user for most databases), then the name of the connected task hub will be "dbo". Task hubs provide data isolation, ensuring that two users in the same database will not be able to access each other's data.

Shared schema mode is available starting in the v1.0.0 version of the MSSQL storage provider. The benefit of this mode is that fewer database objects need to be created in the database. It also enables high-privileged user accounts to write SQL queries that span multiple tenants. The downside of this mode is that schema updates must be applied to all tenants at once, which increases the risk associated with schema upgrades.

### Rolling upgrades

Apps that use the same SQL schema also share its stored procedures and user-defined table types. Provider minor and patch releases preserve these database contracts so independently deployed apps can run different provider versions during a rolling upgrade. Start with a non-production environment and upgrade all apps using the shared schema promptly.

When you upgrade a shared schema to v1.9.1, no jobs move. Existing database users normally keep their hubs, including hubs they already shared. Unmapped users created after the upgrade get the [new hub name format](taskhubs.md#configuring-task-hub-names). If a new name matches an old one under the database's collation, both refer to the same hub. The upgrade creates one empty `TaskHubMappings` table per schema. This requires `CREATE TABLE` in the database and `ALTER` on the schema. If the installer only has schema-level permissions, have a database owner apply the migration first. Runtime apps need no new permissions.

**Users with restricted metadata visibility:** The upgrade saves the database security identifiers (SIDs) of users it can see. An app whose user cannot read its own `sys.database_principals` row (for example, because of `DENY VIEW DEFINITION`) can still use its saved SID to find its original hub. Running the upgrade as `db_owner` lets it register all users without granting the apps any new permissions.

If the upgrade could not register every user and a hidden user's SID was not saved, the provider checks whether that user's old hub name had data **at upgrade time**. If it did, hub lookups stop rather than risk routing a different user to that data. Have a database owner run the following once for the affected schema (replace `dt` with your schema name), then retry the operation:

```sql
EXEC dt._UpdateVersion @RegisterTaskHubUsers = 1;
```

Registration restores access to populated hubs for users that predate the upgrade. A new user reusing an old name gets a separate hub. If the old hub was empty at upgrade time, an unregistered hidden user can start work immediately in a new-format hub; registration leaves that work there. For a pre-upgrade user in this last case, later restoring catalog visibility can switch the app back to the old name. Drain pending work before changing that permission.

**Reusing a username:** Before v1.9.1, if you dropped the database user `Billing` and gave a different account the same username, that account used the original `Billing` hub. After the schema upgrade, a different account created as `Billing` gets its own hub with an account-specific suffix unless the owner has explicitly pinned that username.

If an app connects only through a Windows group, it keeps its old hub name only if it can see a group that was already mapped to the database and the hub contained data at upgrade time. Otherwise, the new hub name identifies the individual Windows account, not the group. Registering individual database users does not change this group-only rule.

A major provider release may intentionally include breaking database-contract changes. Coordinate those upgrades across every app using the schema, or configure isolated schema mode so each app can upgrade independently. Merely using separate task hubs or login credentials does not isolate schema versions.

#### Pinning a database user to a hub

Before a restore, login remap (`ALTER USER ... WITH LOGIN`), or managed identity replacement, record `SELECT USER_NAME(), dt.CurrentTaskHub()` on the app's connection. A changed SID or principal ID can change an automatically generated hub name. To retain or recover the old assignment, stop the affected workers and have the table owner (normally `dbo`) insert the **exact database username and exact previous hub key**. For example, for an app whose old hub was literally `Billing`:

```sql
INSERT INTO dt.TaskHubMappings ([UserName], [TaskHub]) VALUES (N'Billing', 'Billing');
```

Use your schema in place of `dt`. For a generated key, supply the whole key including its suffix; the provider never guesses it or fills in mappings. Confirm `dt.CurrentTaskHub()` on the app's connection before restarting. The username match is Unicode and case-sensitive. An unlisted username follows normal routing; application-name mode ignores this table entirely. Direct writes are denied to `public`, including ordinary `db_datawriter` users. Use the table owner, not merely a member of `db_owner`, for direct edits.

**Treat a pin as a grant of access to the entire hub.** It survives login remaps and recreation of the *same database username*, even for a different identity. Remove the row **before** reassigning that name to someone else. Deleting the row restores automatic routing; changing or deleting a pin does not move pending jobs or history. If two users already shared a hub, pinning one to a different hub separates future work, not the existing rows.

#### Checking a group-only Microsoft Entra connection on Azure SQL

The Windows group rule above checks `sys.user_token.type = 'WINDOWS GROUP'`. Azure SQL [documents `X` for an Entra group in `sys.database_principals`](https://learn.microsoft.com/sql/relational-databases/system-catalog-views/sys-database-principals-transact-sql), but [the token view](https://learn.microsoft.com/sql/relational-databases/system-catalog-views/sys-user-token-transact-sql) does not document an Entra group label. These are different columns. Don't assume the Windows rule matches an Entra connection or that a group SID identifies an individual member.

Run this read-only diagnostic **on a real connection admitted only through the non-admin Entra group**, not as the administrator or through `EXECUTE AS`. It returns no usernames or raw SIDs. Optionally fill in the member's Entra object ID locally to check whether the login SID identifies the member:

```sql
DECLARE @memberObjectID uniqueidentifier = NULL;
DECLARE @id int = DATABASE_PRINCIPAL_ID(), @loginSID varbinary(85) = SUSER_SID();
SELECT @id AS DatabasePrincipalID,
       (SELECT type FROM sys.database_principals WHERE principal_id = @id) AS CurrentCatalogType,
       DATALENGTH(@loginSID) AS LoginSidBytes,
       CASE WHEN @memberObjectID IS NULL OR @loginSID IS NULL THEN NULL
            WHEN @loginSID = CONVERT(binary(16), @memberObjectID) THEN 1 ELSE 0 END AS LoginSidMatchesMember;

SELECT T.type AS TokenType, T.usage AS TokenUsage, P.type AS CatalogType,
       CASE WHEN T.principal_id = @id THEN 1 ELSE 0 END AS IsCurrentPrincipal,
       CASE WHEN P.sid = T.sid THEN 1 ELSE 0 END AS TokenSidMatchesCatalog,
       CASE WHEN @loginSID IS NULL OR T.sid IS NULL THEN NULL
            WHEN T.sid = @loginSID THEN 1 ELSE 0 END AS TokenSidMatchesLogin
FROM sys.user_token T
LEFT JOIN sys.database_principals P ON P.principal_id = T.principal_id;
```

For an unpinned user in credential-based mode, `NULL` or `0` for `DatabasePrincipalID` selects the group-only branch; a nonzero ID takes a different path (`1` is `dbo`). In the group-only branch, a token type other than `WINDOWS GROUP` will not match the current legacy-group predicate. A null `LoginSidBytes` means `SUSER_SID()` supplied no SID for the generated key. Microsoft [documents a null SID for members of an Entra administrator group](https://learn.microsoft.com/azure/azure-sql/database/authentication-azure-ad-logins#microsoft-entra-group-server-principal-limitations); this does not establish what an ordinary group-only member sees. Repeat as a second group member to distinguish per-member behavior from a shared group identity.

### Enabling shared schema multitenancy

Shared schema multitenancy is enabled by default. You do not need to configure a task hub name in code or configuration; the provider assigns one based on the database user.

The following T-SQL can be used to _disable_ shared schema multitenancy:

```sql
-- Disable multi-tenancy mode
EXECUTE dt.SetGlobalSetting @Name='TaskHubMode', @Value=0
```

The value `0` instructs all runtime stored procedures to instead infer the current task hub from the [`APP_NAME()`](https://docs.microsoft.com/sql/t-sql/functions/app-name-transact-sql) SQL function. The configured connection string is automatically modified to ensure that `APP_NAME()` is set to the explicitly configured name of the task hub, or `default` if no task hub name is configured.

Shared schema multitenancy can be re-enabled using the following T-SQL:

```sql
-- Enable multi-tenancy mode
EXECUTE dt.SetGlobalSetting @Name='TaskHubMode', @Value=1
```

!> Enabling or disabling shared schema multitenancy may result in subsequent logins using a different task hub name. Any orchestrations or entities created using a previous task hub names will not be visible to an app that switches to a new task hub name. Switching between task hub modes must therefore be done with careful planning and should not be done while apps are actively running.

## Isolated schema mode

Isolated schema mode provisions an independent set of database objects (tables, views, stored procedures, etc.) for each tenant. This increases reliability and security for multiple services that are independently deployed in the same database, allowing each service control over their own schema and further isolation between service's data. For example, it's also possible to provide a degree of storage isolation for tables of particular tenants using [SQL Server Filegroups](https://docs.microsoft.com/sql/relational-databases/databases/database-files-and-filegroups?view=sql-server-ver16) (note that there is no automatic support for this). Isolated schema mode also allows schema versions to be managed independently for each tenant.

Isolated schema mode is available starting in the v1.1.0 release of the MSSQL storage provider.

### Managing custom schemas

For Azure Functions apps, you can configure a custom schema name in the Azure Functions **host.json** file.

```json
{
  "version": "2.0",
  "extensions": {
    "durableTask": {
      "storageProvider": {
        "type": "mssql",
        "connectionStringName": "SQLDB_Connection",
        "schemaName": "MyCustomSchemaName"
      }
    }
  }
}
```

For self-hosted DTFx app that opt for custom schema name, you can configure the schema name directly in the `SqlOrchestrationServiceSettings` constructor.

```csharp
var settings = new SqlOrchestrationServiceSettings(
    connectionString: Environment.GetEnvironmentVariable("SQLDB_Connection"),
    schemaName: "MyCustomSchemaName");
```

If no schema name name is explicitly configured, the default value `dt` will be used. Note that changing the value requires a restart of the app for the change to take effect.

## Managing user credentials

Once multitenancy is enabled, each tenant must be given its own login and user ID for the target database. To ensure that each tenant can only access its own data, you should add each user to the `{schema_name}_runtime` role that is created automatically by the database setup scripts. By default, this is `dt_runtime` since the default schema name is `dt`.

The following SQL statements illustrate how this can be done for a SQL database that supports username/password authentication.

```sql
-- create the new login credentials
CREATE LOGIN {login_name} WITH PASSWORD = {pw}
GO

-- create a user account associated with the new login credentials
CREATE USER {username} FOR LOGIN {login_name}
GO

-- add the user to the restricted dt_runtime role
ALTER ROLE {schema_name}_runtime ADD MEMBER {username}
GO
```

Each tenant should then use a SQL connection string with the above login credentials for their assigned user account. See [this SQL Server documentation](https://docs.microsoft.co/sql/relational-databases/security/authentication-access/create-a-database-user) for more information about how to create and manage database users.

?> Renaming a database user can send the app to a different hub. For example, if you rename `Billing` to `Finance`, pending jobs stay in the old hub. Do not rely on recreating a user with the same name to recover those jobs.
