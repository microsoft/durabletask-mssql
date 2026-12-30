-- Copyright (c) Microsoft Corporation.
-- Licensed under the MIT License.

-- PERSISTENT SCHEMA OBJECTS (tables, indexes, types, etc.)
--
-- The contents of this file must never be changed after
-- being published. Any schema changes must be done in
-- new schema-{major}.{minor}.{patch}.sql scripts.

IF OBJECT_ID(N'__SchemaNamePlaceholder__.TaskHubMappings', 'U') IS NULL
BEGIN
    CREATE TABLE __SchemaNamePlaceholder__.TaskHubMappings (
        [UserName] nvarchar(128) COLLATE Latin1_General_100_BIN2 NOT NULL,
        [TaskHub] varchar(50) NOT NULL,
        CONSTRAINT PK_TaskHubMappings PRIMARY KEY ([UserName])
    )
END
