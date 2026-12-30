# Multitenancy

This article describes the multitenancy features of the Durable Task SQL backend and how to enable them.

## Overview

One of the goals for the Microsoft SQL provider for the Durable Task Framework (DTFx) is to enable [multi-tenant deployments](https://en.wikipedia.org/wiki/Multitenancy) with multiple apps sharing the same database. This is often valuable when your organization has many small apps but prefers to manage only a single backend database. When multitenancy is enabled, different apps connect to a shared database using different database login credentials and each app will only have access to its own data.

Note that there are two modes for multi-tenancy, _shared schema_ mode and _isolated schema_ mode.

?> Task hubs isolate data, not shared database resources such as memory or CPU. Use a separate database for each tenant if you need resource isolation.

## Shared schema mode

In shared schema mode, the effective database user determines which [task hub](taskhubs.md) an app uses. Apps that use the same database user share a hub; provision a separate database user for each tenant. The database owner (`dbo`) uses the hub `dbo`.

Shared schema mode is available starting in the v1.0.0 version of the MSSQL storage provider. The benefit of this mode is that fewer database objects need to be created in the database. It also enables high-privileged user accounts to write SQL queries that span multiple tenants. The downside of this mode is that schema updates must be applied to all tenants at once, which increases the risk associated with schema upgrades.

### Rolling upgrades

Apps that use the same SQL schema also share its stored procedures and user-defined table types. Provider minor and patch releases preserve these database contracts so independently deployed apps can run different provider versions during a rolling upgrade. Start with a non-production environment and upgrade all apps using the shared schema promptly.

Starting in v1.9.1, the provider records a cutoff when upgrading an existing schema. An individual database user created before that cutoff keeps the username-based naming rule for the lifetime of the account. As before, renaming the user changes the name used to find its hub; no jobs are moved to the new name. The upgrade uses the usual schema deployment permissions: it does not need to list other database users or require a separate DBA step.

The comparison uses SQL Server's local creation timestamps. A user with the same timestamp as the cutoff gets a generated key. If the server clock moves backward across the cutoff, an account created afterward can appear to predate the upgrade.

The upgrade does not move or delete orchestration data. **If two existing database users already share a hub, they continue sharing it, including future work.** Separating such users requires an administrator to establish ownership of their work; the provider does not guess.

Windows group-only callers are not individually listed in the database user catalog. Old work rows contain a hub name, not the individual caller's SID. A member of a database group created before the cutoff can still reach a populated legacy hub under their old username-based key. Otherwise the generated key uses the **individual Windows account's SID**, not the group's SID. Provision an individual database user for each new tenant rather than adding tenants to a grandfathered group.

For users created after the cutoff, a hub key has a readable name prefix and an **account-specific suffix**, for example `Billing__<32 hex digits>`. The prefix uses up to 16 bytes of the database username in the database's `varchar` encoding. The suffix is derived from the database principal ID and security identifier (SID), not the name. Workers connecting as the same account share a hub; giving a different account the same name does not give it the same suffix. On a fresh schema, all users except `dbo` use the new rule. It applies to all clients of the upgraded schema, including older provider versions.

Renaming the database user does not move any work. For example, renaming `Billing` to `Finance` changes the prefix but keeps the account suffix. Workers then poll `Finance__<suffix>`, while pending work stays in `Billing__<suffix>`. A rename that leaves the stored prefix unchanged does not change the key. Dropping and recreating a user is not a supported way to recover its hub: SQL Server can reuse principal IDs, and a user mapped to the same login can retain its SID.

The provider does not check generated keys against legacy hub names: if a generated key and a legacy name compare equal under the database collation, they refer to the same hub.

A major provider release may intentionally include breaking database-contract changes. Coordinate those upgrades across every app using the schema, or configure isolated schema mode so each app can upgrade independently. Merely using separate task hubs or login credentials does not isolate schema versions.

### Enabling shared schema multitenancy

Shared schema multitenancy is enabled by default. Do not configure a task hub name in code or configuration for this mode. To see the assigned hub, connect as the app's database user and run `SELECT dt.CurrentTaskHub()` (replace `dt` if you use a custom schema). Treat the returned key as opaque.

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
