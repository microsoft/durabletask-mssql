-- Copyright (c) Microsoft Corporation.
-- Licensed under the MIT License.

-- Create custom types. This must be done before creating stored procedures.
-- IMPORTANT: Published table-valued parameter types are immutable outside a major/breaking release.
--            Even adding a nullable column prevents older clients from binding the parameter.
--            Add a versioned type and procedure instead of changing an existing type.
IF TYPE_ID(N'__SchemaNamePlaceholder__.InstanceIDs') IS NULL
    CREATE TYPE __SchemaNamePlaceholder__.InstanceIDs AS TABLE (
        [InstanceID] varchar(100) NOT NULL
    )
GO

IF TYPE_ID(N'__SchemaNamePlaceholder__.MessageIDs') IS NULL
    -- WARNING: Reordering fields is a breaking change!
    CREATE TYPE __SchemaNamePlaceholder__.MessageIDs AS TABLE (
        [InstanceID] varchar(100) NULL,
        [SequenceNumber] bigint NULL
    )
GO

IF TYPE_ID(N'__SchemaNamePlaceholder__.HistoryEvents') IS NULL
    -- WARNING: Reordering fields is a breaking change!
    CREATE TYPE __SchemaNamePlaceholder__.HistoryEvents AS TABLE (
        [InstanceID] varchar(100) NULL,
        [ExecutionID] varchar(50) NULL,
        [SequenceNumber] bigint NULL,
        [EventType] varchar(40) NULL,
        [Name] varchar(300) NULL,
        [RuntimeStatus] varchar(30) NULL,
        [TaskID] int NULL,
        [Timestamp] datetime2 NULL,
        [IsPlayed] bit NULL,
        [VisibleTime] datetime2 NULL,
        [Reason] varchar(max) NULL,
        [PayloadText] varchar(max) NULL,
        [PayloadID] uniqueidentifier NULL,
        [ParentInstanceID] varchar(100) NULL,
        [Version] varchar(100) NULL,
        [TraceContext] varchar(800) NULL
    )
GO

IF TYPE_ID(N'__SchemaNamePlaceholder__.OrchestrationEvents') IS NULL
    -- WARNING: Reordering fields is a breaking change!
    CREATE TYPE __SchemaNamePlaceholder__.OrchestrationEvents AS TABLE (
        [InstanceID] varchar(100) NULL,
        [ExecutionID] varchar(50) NULL,
        [SequenceNumber] bigint NULL,
        [EventType] varchar(40) NULL,
        [Name] varchar(300) NULL,
        [RuntimeStatus] varchar(30) NULL,
        [TaskID] int NULL,
        [VisibleTime] datetime2 NULL,
        [Reason] varchar(max) NULL,
        [PayloadText] varchar(max) NULL,
        [PayloadID] uniqueidentifier NULL,
        [ParentInstanceID] varchar(100) NULL,
        [Version] varchar(100) NULL,
        [TraceContext] varchar(800) NULL,
        [Tags] varchar(8000) NULL
    )
GO

IF TYPE_ID(N'__SchemaNamePlaceholder__.TaskEvents') IS NULL
    -- WARNING: Reordering fields is a breaking change!
    CREATE TYPE __SchemaNamePlaceholder__.TaskEvents AS TABLE (
        [InstanceID] varchar(100) NULL,
        [ExecutionID] varchar(50) NULL,
        [Name] varchar(300) NULL,
        [EventType] varchar(40) NULL,
        [TaskID] int NULL,
        [VisibleTime] datetime2 NULL,
        [LockedBy] varchar(100) NULL,
        [LockExpiration] datetime2 NULL,
        [Reason] varchar(max) NULL,
        [PayloadText] varchar(max) NULL,
        [PayloadID] uniqueidentifier NULL,
        [Version] varchar(100) NULL,
        [TraceContext] varchar(800) NULL,
        [Tags] varchar(8000) NULL
    )
GO


CREATE OR ALTER FUNCTION __SchemaNamePlaceholder__.CurrentTaskHub()
    RETURNS varchar(50)
    WITH EXECUTE AS CALLER
AS
BEGIN
    -- Task Hub modes:
    -- 0: Task hub names are set by the app
    -- 1: Task hub names are inferred from the user credential
    DECLARE @taskHubMode sql_variant = (SELECT TOP 1 [Value] FROM GlobalSettings WHERE [Name] = 'TaskHubMode');

    IF @taskHubMode = 1
    BEGIN
        DECLARE @userName sysname = USER_NAME()
        DECLARE @mappedHub varchar(50) = (SELECT [TaskHub] FROM __SchemaNamePlaceholder__.TaskHubMappings WHERE [UserName] = @userName)
        IF @mappedHub IS NOT NULL RETURN @mappedHub

        DECLARE @principalID int = ISNULL(DATABASE_PRINCIPAL_ID(), 0)
        IF @principalID = 1 RETURN 'dbo'

        DECLARE @cutoff datetime = (SELECT CONVERT(datetime, [Value]) FROM GlobalSettings WHERE [Name] = 'TaskHubIdentity:Cutoff')
        DECLARE @principalSID varbinary(85)
        DECLARE @created datetime
        IF @principalID <> 0
            SELECT @principalSID = sid, @created = create_date FROM sys.database_principals WHERE principal_id = @principalID

        DECLARE @legacyHub varchar(50)
        IF @cutoff IS NOT NULL
        BEGIN
            -- The legacy convention for generating the hub name.
            -- This can lead to collisions if two hub names share the same 150-byte prefix
            DECLARE @legacyName varchar(150) = ISNULL(@userName, 'default')
            SET @legacyHub = CASE WHEN LEN(@legacyName) > 50
                THEN CONVERT(varchar(16), @legacyName) + '__' + CONVERT(varchar(32), HASHBYTES('MD5', @legacyName), 2)
                ELSE @legacyName END
        END

        -- Explicit user with a hidden catalog row (e.g. DENY VIEW DEFINITION): identify it by its token SID.
        IF @principalID <> 0 AND @principalSID IS NULL
        BEGIN
            SELECT @principalSID = T.sid FROM sys.user_token T WHERE T.principal_id = @principalID
            -- A scalar function cannot THROW; the conversion error carries the diagnostic to the caller.
            IF @principalSID IS NULL
                RETURN CONVERT(int, 'Durable Task: cannot identify the current database user from its token.')

            IF @cutoff IS NOT NULL
            BEGIN
                DECLARE @usersComplete bit = CASE WHEN EXISTS (SELECT 1 FROM GlobalSettings
                    WHERE [Name] = 'TaskHubIdentity:UsersComplete') THEN 1 ELSE 0 END
                -- If we recorded the user's SID before the cutoff, then it is definitely a legacy user so return the legacy hub name
                IF EXISTS (SELECT 1 FROM GlobalSettings WHERE [Name] = 'TaskHubIdentity:User:' + CONVERT(varchar(170), @principalSID, 2))
                    RETURN @legacyHub
                -- Otherwise if the hub did exist before, but we were not able to obtain a complete list of users, then we cannot be sure that
                -- if the current user is legacy or not. If the legacy hub had no work then we can return a new hub either way, but if we did
                -- we must repor the error to the user rather than guessing
                IF @usersComplete = 0 AND EXISTS (SELECT 1 FROM GlobalSettings WHERE [Name] = 'TaskHubIdentity:LegacyGroup:' + @legacyHub)
                    RETURN CONVERT(int, 'Durable Task: cannot resolve the legacy task hub. As db_owner, run EXEC __SchemaNamePlaceholder__._UpdateVersion @RegisterTaskHubUsers = 1.')
            END
        END

        -- These callers have no individual database user. Keep a populated hub only if a Windows (G)
        -- or Microsoft Entra (X) group in the caller's token was in the database before the upgrade.
        ELSE IF @principalID = 0
        BEGIN
            SET @principalSID = SUSER_SID()
            IF @cutoff IS NOT NULL AND EXISTS (SELECT 1 FROM sys.user_token T JOIN sys.database_principals P
                ON P.principal_id = T.principal_id AND P.sid = T.sid
                WHERE P.type IN ('G', 'X') AND P.create_date < @cutoff)
                AND EXISTS (SELECT 1 FROM GlobalSettings WHERE [Name] = 'TaskHubIdentity:LegacyGroup:' + @legacyHub)
                RETURN @legacyHub
        END

        -- Normal database user: the creation date is visible, so compare that directly against the cutoff to determine if they are
        -- a legacy user or not
        ELSE
        BEGIN
            IF @created < @cutoff RETURN @legacyHub
            IF @cutoff IS NOT NULL AND EXISTS (SELECT 1 FROM GlobalSettings
                WHERE [Name] = 'TaskHubIdentity:User:' + CONVERT(varchar(170), @principalSID, 2))
                RETURN @legacyHub
        END

        -- The principal ID separates explicit users; the SID also distinguishes group members and reused IDs.
        RETURN CONVERT(varchar(16), @userName) + '__' + CONVERT(varchar(32),
            HASHBYTES('SHA2_256', CONVERT(binary(4), @principalID) + @principalSID), 2)
    END

    DECLARE @taskHub varchar(150)
    IF @taskHubMode = 0
        SET @taskHub = APP_NAME()

    IF @taskHub IS NULL
        SET @taskHub = 'default'

    -- if the name is too long, keep the first 16 characters and hash the rest
    IF LEN(@taskHub) > 50
        SET @taskHub = CONVERT(varchar(16), @taskHub) + '__' + CONVERT(varchar(32), HASHBYTES('MD5', @taskHub), 2)

    RETURN @taskHub
END
GO


CREATE OR ALTER FUNCTION __SchemaNamePlaceholder__.GetScaleMetric()
    RETURNS INT
    WITH EXECUTE AS CALLER
AS
BEGIN
    DECLARE @taskHub varchar(50) = __SchemaNamePlaceholder__.CurrentTaskHub()
    DECLARE @now datetime2 = SYSUTCDATETIME()

    DECLARE @liveInstances bigint = 0
    DECLARE @liveTasks bigint = 0

    SELECT
        @liveInstances = COUNT_BIG(DISTINCT E.[InstanceID]),
        @liveTasks = COUNT_BIG(T.[InstanceID])
    FROM Instances I WITH (NOLOCK)
        LEFT OUTER JOIN NewEvents E WITH (NOLOCK) ON E.[TaskHub] = @taskHub AND E.[InstanceID] = I.[InstanceID]
        LEFT OUTER JOIN NewTasks T WITH (NOLOCK) ON T.[TaskHub] = @taskHub AND T.[InstanceID] = I.[InstanceID]
    WHERE
        I.[TaskHub] = @taskHub
        AND I.[RuntimeStatus] IN ('Pending', 'Running')
        AND (E.[VisibleTime] IS NULL OR @now > E.[VisibleTime])

    RETURN @liveInstances + @liveTasks
END
GO


CREATE OR ALTER FUNCTION __SchemaNamePlaceholder__.GetScaleRecommendation(@MaxOrchestrationsPerWorker real, @MaxActivitiesPerWorker real)
    RETURNS INT
    WITH EXECUTE AS CALLER
AS
BEGIN
    DECLARE @taskHub varchar(50) = __SchemaNamePlaceholder__.CurrentTaskHub()
    DECLARE @now datetime2 = SYSUTCDATETIME()

    DECLARE @liveInstances bigint = 0
    DECLARE @liveTasks bigint = 0

    SELECT
        @liveInstances = COUNT_BIG(DISTINCT E.[InstanceID]),
        @liveTasks = COUNT_BIG(T.[InstanceID])
    FROM Instances I WITH (NOLOCK)
        LEFT OUTER JOIN NewEvents E WITH (NOLOCK) ON E.[TaskHub] = @taskHub AND E.[InstanceID] = I.[InstanceID]
        LEFT OUTER JOIN NewTasks T WITH (NOLOCK) ON T.[TaskHub] = @taskHub AND T.[InstanceID] = I.[InstanceID]
    WHERE
        I.[TaskHub] = @taskHub
        AND I.[RuntimeStatus] IN ('Pending', 'Running')
        AND (E.[VisibleTime] IS NULL OR E.[VisibleTime] < @now)

    IF @MaxOrchestrationsPerWorker < 1 SET @MaxOrchestrationsPerWorker = 1
    IF @MaxActivitiesPerWorker < 1 SET @MaxActivitiesPerWorker = 1

    DECLARE @recommendedWorkersForOrchestrations int = CEILING(@liveInstances / @MaxOrchestrationsPerWorker)
    DECLARE @recommendedWorkersForActivities int = CEILING(@liveTasks / @MaxActivitiesPerWorker)

    RETURN @recommendedWorkersForOrchestrations + @recommendedWorkersForActivities
END
GO


CREATE OR ALTER VIEW __SchemaNamePlaceholder__.vInstances
AS
    SELECT
        I.[TaskHub],
        I.[InstanceID],
        I.[ExecutionID],
        I.[Name],
        I.[Version],
        I.[CreatedTime],
        I.[LastUpdatedTime],
        I.[CompletedTime],
        I.[RuntimeStatus],
        I.[TraceContext],
        (SELECT TOP 1 [Text] FROM Payloads P WHERE
            P.[TaskHub] = __SchemaNamePlaceholder__.CurrentTaskHub() AND
            P.[InstanceID] = I.[InstanceID] AND
            P.[PayloadID] = I.[CustomStatusPayloadID]) AS [CustomStatusText],
        (SELECT TOP 1 [Text] FROM Payloads P WHERE
            P.[TaskHub] = __SchemaNamePlaceholder__.CurrentTaskHub() AND
            P.[InstanceID] = I.[InstanceID] AND
            P.[PayloadID] = I.[InputPayloadID]) AS [InputText],
        (SELECT TOP 1 [Text] FROM Payloads P WHERE 
            P.[TaskHub] = __SchemaNamePlaceholder__.CurrentTaskHub() AND
            P.[InstanceID] = I.[InstanceID] AND
            P.[PayloadID] = I.[OutputPayloadID]) AS [OutputText],
        I.[ParentInstanceID]
    FROM Instances I
    WHERE
        I.[TaskHub] = __SchemaNamePlaceholder__.CurrentTaskHub()
GO

CREATE OR ALTER VIEW __SchemaNamePlaceholder__.vHistory
AS
    SELECT
        H.[TaskHub],
        H.[InstanceID],
	    H.[ExecutionID],
        H.[SequenceNumber],
	    H.[EventType],
	    H.[TaskID],
	    H.[Timestamp],
	    H.[IsPlayed],
	    H.[Name],
	    H.[RuntimeStatus],
        H.[VisibleTime],
        H.[TraceContext],
	    (SELECT TOP 1 [Text] FROM Payloads P WHERE
            P.[TaskHub] = __SchemaNamePlaceholder__.CurrentTaskHub() AND
            P.[InstanceID] = H.[InstanceID] AND
            P.[PayloadID] = H.[DataPayloadID]) AS [Payload]
    FROM History H
    WHERE
        H.[TaskHub] = __SchemaNamePlaceholder__.CurrentTaskHub()
GO


CREATE OR ALTER PROCEDURE __SchemaNamePlaceholder__.CreateInstance
    @Name varchar(300),
    @Version varchar(100) = NULL,
    @InstanceID varchar(100) = NULL,
    @ExecutionID varchar(50) = NULL,
    @InputText varchar(MAX) = NULL,
    @StartTime datetime2 = NULL,
    @DedupeStatuses varchar(MAX) = 'Pending,Running',
    @TraceContext varchar(800) = NULL,
    @Tags varchar(8000) = NULL
AS
BEGIN
    DECLARE @TaskHub varchar(50) = __SchemaNamePlaceholder__.CurrentTaskHub()
    DECLARE @EventType varchar(30) = 'ExecutionStarted'
    DECLARE @RuntimeStatus varchar(30) = 'Pending'

    -- Check for instance ID collisions
    IF @InstanceID IS NULL
    BEGIN
        SET @InstanceID = NEWID()
    END
    ELSE
    BEGIN
        BEGIN TRANSACTION

        DECLARE @existingStatus varchar(30) = (
            SELECT TOP 1 existing.[RuntimeStatus]
            FROM Instances existing WITH (HOLDLOCK)
            WHERE [TaskHub] = @TaskHub AND [InstanceID] = @InstanceID
        )

        -- Instance IDs can be overwritten only if the orchestration is in a terminal state
        --IF @existingStatus IN ('Pending', 'Running')
        IF @existingStatus IN (SELECT value FROM STRING_SPLIT(@DedupeStatuses, ','))
        BEGIN
            DECLARE @msg nvarchar(4000) = FORMATMESSAGE('Cannot create instance with ID ''%s'' because a pending or running instance with ID already exists.', @InstanceID);
            ROLLBACK TRANSACTION;
            THROW 50001, @msg, 1;
        END
        ELSE IF @existingStatus IS NOT NULL
        BEGIN
            -- Purge the existing instance data so that it can be overwritten
            DECLARE @instancesToPurge InstanceIDs
            INSERT INTO @instancesToPurge VALUES (@InstanceID)
            EXEC __SchemaNamePlaceholder__.PurgeInstanceStateByID @instancesToPurge
        END

        COMMIT TRANSACTION
    END

    IF @ExecutionID IS NULL
    BEGIN
        SET @ExecutionID = NEWID()
    END

    BEGIN TRANSACTION
    
    -- *** IMPORTANT ***
    -- To prevent deadlocks, it is important to maintain consistent table access
    -- order across all stored procedures that execute within a transaction.
    -- Table order for this sproc: Payloads --> Instances --> NewEvents
    
    DECLARE @InputPayloadID uniqueidentifier
    IF @InputText IS NOT NULL
    BEGIN
        SET @InputPayloadID = NEWID()
        INSERT INTO Payloads ([TaskHub], [InstanceID], [PayloadID], [Text])
        VALUES (@TaskHub, @InstanceID, @InputPayloadID, @InputText)
    END

    INSERT INTO Instances (
        [Name],
        [Version],
        [TaskHub],
        [InstanceID],
        [ExecutionID],
        [RuntimeStatus],
        [InputPayloadID],
        [TraceContext],
        [Tags])
    VALUES (
        @Name,
        @Version,
        @TaskHub,
        @InstanceID,
        @ExecutionID,
        @RuntimeStatus,
        @InputPayloadID,
        @TraceContext,
        @Tags
    )

    INSERT INTO NewEvents (
        [Name],
        [TaskHub],
        [InstanceID],
        [ExecutionID],
        [RuntimeStatus],
        [VisibleTime],
        [EventType],
        [TraceContext],
        [PayloadID]
    ) VALUES (
        @Name,
        @TaskHub,
        @InstanceID,
        @ExecutionID,
        @RuntimeStatus,
        @StartTime,
        @EventType,
        @TraceContext,
        @InputPayloadID)

    COMMIT TRANSACTION
END
GO


CREATE OR ALTER PROCEDURE __SchemaNamePlaceholder__.GetInstanceHistory
    @InstanceID varchar(100),
    @GetInputsAndOutputs bit = 0
AS
BEGIN
    DECLARE @TaskHub varchar(50) = __SchemaNamePlaceholder__.CurrentTaskHub()
    DECLARE @ParentInstanceID varchar(100)
    DECLARE @Version varchar(100)
    DECLARE @Tags varchar(8000)
    
    SELECT
        @ParentInstanceID = [ParentInstanceID],
        @Version = [Version],
        @Tags = [Tags]
    FROM Instances WHERE [InstanceID] = @InstanceID

    SELECT
        H.[InstanceID],
        H.[ExecutionID],
        H.[SequenceNumber],
        H.[EventType],
        H.[Name],
        H.[RuntimeStatus],
        H.[TaskID],
        H.[Timestamp],
        H.[IsPlayed],
        H.[VisibleTime],
        P.[Reason],
        (CASE WHEN @GetInputsAndOutputs = 0 THEN NULL ELSE P.[Text] END) AS [PayloadText],
        [PayloadID],
        @ParentInstanceID as [ParentInstanceID],
        @Version as [Version],
        H.[TraceContext],
        @Tags as [Tags]
    FROM History H WITH (INDEX (PK_History))
        LEFT OUTER JOIN Payloads P ON
            P.[TaskHub] = @TaskHub AND
            P.[InstanceID] = H.[InstanceID] AND
            P.[PayloadID] = H.[DataPayloadID]
    WHERE
        H.[TaskHub] = @TaskHub AND
        H.[InstanceID] = @InstanceID
    ORDER BY H.[SequenceNumber] ASC
END
GO


CREATE OR ALTER PROCEDURE __SchemaNamePlaceholder__.RaiseEvent
    @Name varchar(300),
    @InstanceID varchar(100) = NULL,
    @PayloadText varchar(MAX) = NULL,
    @DeliveryTime datetime2 = NULL
AS
BEGIN
    BEGIN TRANSACTION

    DECLARE @TaskHub varchar(50) = __SchemaNamePlaceholder__.CurrentTaskHub()

    -- External event messages must target new instances or they must use
    -- the "auto start" instance ID format of @orchestrationname@identifier.
    IF NOT EXISTS (
        SELECT 1
        FROM Instances I
        WHERE [TaskHub] = @TaskHub AND I.[InstanceID] = @InstanceID)
    BEGIN
        INSERT INTO Instances (
            [TaskHub],
            [InstanceID],
            [ExecutionID],
            [Name],
            [Version],
            [RuntimeStatus])
        SELECT
            @TaskHub,
            @InstanceID,
            NEWID(),
            SUBSTRING(@InstanceID, 2, CHARINDEX('@', @InstanceID, 2) - 2),
            '',
            'Pending'
        WHERE LEFT(@InstanceID, 1) = '@' AND CHARINDEX('@', @InstanceID, 2) > 2

        -- The instance ID is not auto-start and doesn't already exist, so we fail.
        IF @@ROWCOUNT = 0
        BEGIN
          ROLLBACK TRANSACTION;
          THROW 50000, 'The instance does not exist.', 1; 
        END
    END

    -- Payloads are stored separately from the events
    DECLARE @PayloadID uniqueidentifier = NULL
    IF @PayloadText IS NOT NULL
    BEGIN
        SET @PayloadID = NEWID()
        INSERT INTO Payloads ([TaskHub], [InstanceID], [PayloadID], [Text])
        VALUES (@TaskHub, @InstanceID, @PayloadID, @PayloadText)
    END

    INSERT INTO NewEvents (
        [Name],
        [TaskHub],
        [InstanceID],
        [EventType],
        [VisibleTime],
        [PayloadID]
    ) VALUES (
        @Name,
        @TaskHub,
        @InstanceID,
        'EventRaised',
        @DeliveryTime,
        @PayloadID)

    COMMIT TRANSACTION

END
GO

CREATE OR ALTER PROCEDURE __SchemaNamePlaceholder__.TerminateInstance
    @InstanceID varchar(100),
    @Reason varchar(max) = NULL
AS
BEGIN
    BEGIN TRANSACTION

    -- *** IMPORTANT ***
    -- To prevent deadlocks, it is important to maintain consistent table access
    -- order across all stored procedures that execute within a transaction.
    -- Table order for this sproc: Instances --> (Payloads --> Instances --> NewEvents)  

    DECLARE @TaskHub varchar(50) = __SchemaNamePlaceholder__.CurrentTaskHub()

    DECLARE @existingStatus varchar(30)
    DECLARE @existingLockExpiration datetime2(7)

    -- Get the status of an existing orchestration
    SELECT TOP 1
        @existingStatus = existing.[RuntimeStatus],
        @existingLockExpiration = existing.[LockExpiration]
    FROM Instances existing WITH (HOLDLOCK)
    WHERE [TaskHub] = @TaskHub AND [InstanceID] = @InstanceID

    IF @existingStatus IS NULL
    BEGIN
        ROLLBACK TRANSACTION;
        THROW 50000, 'The instance does not exist.', 1;
    END

    DECLARE @now datetime2(7) = SYSUTCDATETIME()

    IF @existingStatus IN ('Running', 'Pending', 'Suspended')
    BEGIN
        -- Create a payload to store the reason, if any
        DECLARE @PayloadID uniqueidentifier = NULL
        IF @Reason IS NOT NULL
        BEGIN
            -- Note that we don't use the Reason column for the Reason with terminate events
            SET @PayloadID = NEWID()
            INSERT INTO Payloads ([TaskHub], [InstanceID], [PayloadID], [Text])
            VALUES (@TaskHub, @InstanceID, @PayloadID, @Reason)
        END

        -- Check the status of the orchestration to determine which termination path to take
        IF @existingStatus = 'Pending' AND (@existingLockExpiration IS NULL OR @existingLockExpiration <= @now)
        BEGIN
            -- The orchestration hasn't started yet - transition it directly to the Terminated state and delete
            -- any pending messages
            UPDATE Instances SET
                [RuntimeStatus] = 'Terminated',
                [LastUpdatedTime] = @now,
                [CompletedTime] = @now,
                [OutputPayloadID] = @PayloadID,
                [LockExpiration] = NULL -- release the lock, if any
            WHERE [TaskHub] = @TaskHub AND [InstanceID] = @InstanceID

            DELETE FROM NewEvents WHERE [TaskHub] = @TaskHub AND [InstanceID] = @InstanceID
        END
        ELSE
        BEGIN
            -- The orchestration has actually started running in this case
            IF NOT EXISTS (
                SELECT TOP (1) 1 FROM NewEvents
                WHERE [TaskHub] = @TaskHub AND [InstanceID] = @InstanceID AND [EventType] = 'ExecutionTerminated'
            )
            BEGIN
                INSERT INTO NewEvents (
                    [TaskHub],
                    [InstanceID],
                    [EventType],
                    [PayloadID]
                ) VALUES (
                    @TaskHub,
                    @InstanceID,
                    'ExecutionTerminated',
                    @PayloadID)
            END
        END
    END

    COMMIT TRANSACTION
END
GO


CREATE OR ALTER PROCEDURE __SchemaNamePlaceholder__.PurgeInstanceStateByID
    @InstanceIDs InstanceIDs READONLY
AS
BEGIN
    DECLARE @TaskHub varchar(50) = __SchemaNamePlaceholder__.CurrentTaskHub()

    BEGIN TRANSACTION

    DELETE FROM NewEvents WHERE [TaskHub] = @TaskHub AND [InstanceID] IN (SELECT [InstanceID] FROM @InstanceIDs)
    DELETE FROM NewTasks  WHERE [TaskHub] = @TaskHub AND [InstanceID] IN (SELECT [InstanceID] FROM @InstanceIDs)
    DELETE FROM Instances WHERE [TaskHub] = @TaskHub AND [InstanceID] IN (SELECT [InstanceID] FROM @InstanceIDs)
    DECLARE @deletedInstances int = @@ROWCOUNT
    DELETE FROM History  WHERE [TaskHub] = @TaskHub AND [InstanceID] IN (SELECT [InstanceID] FROM @InstanceIDs)
    DELETE FROM Payloads WHERE [TaskHub] = @TaskHub AND [InstanceID] IN (SELECT [InstanceID] FROM @InstanceIDs)

    COMMIT TRANSACTION

    -- return the number of deleted instances
    RETURN @deletedInstances
END
GO


CREATE OR ALTER PROCEDURE __SchemaNamePlaceholder__.PurgeInstanceStateByTime
    @ThresholdTime datetime2,
    @FilterType tinyint = 0
AS
BEGIN
    DECLARE @TaskHub varchar(50) = __SchemaNamePlaceholder__.CurrentTaskHub()

    DECLARE @instanceIDs InstanceIDs

    IF @FilterType = 0 -- created time
    BEGIN
        INSERT INTO @instanceIDs
            SELECT [InstanceID] FROM Instances
            WHERE [TaskHub] = @TaskHub AND [RuntimeStatus] IN ('Completed', 'Terminated', 'Failed')
                AND [CreatedTime] <= @ThresholdTime
    END
    ELSE IF @FilterType = 1 -- completed time
    BEGIN
        INSERT INTO @instanceIDs
            SELECT [InstanceID] FROM Instances
            WHERE [TaskHub] = @TaskHub AND [RuntimeStatus] IN ('Completed', 'Terminated', 'Failed')
                AND [CompletedTime] <= @ThresholdTime
    END
    ELSE
    BEGIN
        DECLARE @msg nvarchar(100) = FORMATMESSAGE('Unknown or unsupported filter type: %d', @FilterType);
        THROW 50000, @msg, 1;
    END

    DECLARE @deletedInstances int
    EXECUTE @deletedInstances = __SchemaNamePlaceholder__.PurgeInstanceStateByID @instanceIDs
    RETURN @deletedInstances
END
GO

CREATE OR ALTER PROCEDURE __SchemaNamePlaceholder__.SetGlobalSetting
    @Name varchar(300),
    @Value sql_variant
AS
BEGIN
    IF @Name LIKE 'TaskHubIdentity:%'
        THROW 50000, 'Task hub identity metadata is managed by the schema upgrade.', 1;

    BEGIN TRANSACTION
 
    UPDATE GlobalSettings WITH (UPDLOCK, HOLDLOCK)
    SET
        [Value] = @Value,
        [Timestamp] = SYSUTCDATETIME(),
        [LastModifiedBy] = USER_NAME()
    WHERE
        [Name] = @Name
 
    IF @@ROWCOUNT = 0
    BEGIN
        INSERT INTO GlobalSettings ([Name], [Value]) VALUES (@Name, @Value)
    END
 
    COMMIT TRANSACTION
END
GO


CREATE OR ALTER PROCEDURE __SchemaNamePlaceholder__._LockNextOrchestration
    @BatchSize int,
    @LockedBy varchar(100),
    @LockExpiration datetime2,
    -- Orchestration type: NULL = any, 0 = orchestration, 1 = entity
    @OrchestrationType BIT = NULL
AS
BEGIN
    DECLARE @now datetime2 = SYSUTCDATETIME()
    DECLARE @instanceID varchar(100)
    DECLARE @parentInstanceID varchar(100)
    DECLARE @version varchar(100)
    DECLARE @runtimeStatus varchar(30)
    DECLARE @tags varchar(8000)
    DECLARE @TaskHub varchar(50) = __SchemaNamePlaceholder__.CurrentTaskHub()

    BEGIN TRANSACTION

    -- *** IMPORTANT ***
    -- To prevent deadlocks, it is important to maintain consistent table access
    -- order across all stored procedures that execute within a transaction.
    -- Table order for this sproc: Instances --> NewEvents --> Payloads --> History

    -- Lock the first active instance that has pending messages.
    -- Delayed events from durable timers will have a non-null VisibleTime value.
    -- Non-active instances will never have their messages or history read.
    UPDATE TOP (1) Instances WITH (READPAST)
    SET
        [LockedBy] = @LockedBy,
	    [LockExpiration] = @LockExpiration,
        @instanceID = I.[InstanceID],
        @parentInstanceID = I.[ParentInstanceID],
        @runtimeStatus = I.[RuntimeStatus],
        @version = I.[Version],
        @tags = I.[Tags]
    FROM 
        Instances I WITH (READPAST) INNER JOIN NewEvents E WITH (READPAST) ON
            E.[TaskHub] = @TaskHub AND
            E.[InstanceID] = I.[InstanceID]
    WHERE
        I.TaskHub = @TaskHub AND
	    (I.[LockExpiration] IS NULL OR I.[LockExpiration] < @now) AND
        (E.[VisibleTime] IS NULL OR E.[VisibleTime] < @now) AND
        (@OrchestrationType IS NULL OR
            (@OrchestrationType = 0 AND I.[InstanceID] NOT LIKE '@%@%') OR
            (@OrchestrationType = 1 AND I.[InstanceID] LIKE '@%@%')
        )

    -- Result #1: The list of new events to fetch.
    -- IMPORTANT: DO NOT CHANGE THE ORDER OF RETURNED COLUMNS!
    -- TODO: Update the dequeue count
    SELECT TOP (@BatchSize)
        N.[SequenceNumber],
        N.[Timestamp],
        N.[VisibleTime],
        N.[DequeueCount],
        N.[InstanceID],
        N.[ExecutionID],
        N.[EventType],
        N.[Name],
        N.[RuntimeStatus],
        N.[TaskID],
        P.[Reason],
        P.[Text] AS [PayloadText],
        P.[PayloadID],
        DATEDIFF(SECOND, [Timestamp], @now) AS [WaitTime],
        @parentInstanceID as [ParentInstanceID],
        @version as [Version],
        N.[TraceContext],
        @tags as [Tags]
    FROM NewEvents N
        LEFT OUTER JOIN __SchemaNamePlaceholder__.[Payloads] P ON 
            P.[TaskHub] = @TaskHub AND
            P.[InstanceID] = N.[InstanceID] AND
            P.[PayloadID] = N.[PayloadID]
    WHERE
        N.[TaskHub] = @TaskHub AND
        N.[InstanceID] = @instanceID AND
        (N.[VisibleTime] IS NULL OR N.[VisibleTime] < @now)

    -- Bail if no events are returned - this implies that another thread already took them (???)
    IF @@ROWCOUNT = 0
    BEGIN
        ROLLBACK TRANSACTION
        RETURN
    END

    -- Result #2: Basic information about this instance, including its runtime status
    SELECT @instanceID AS [InstanceID], @runtimeStatus AS [RuntimeStatus]

    -- Result #3: The full event history for the locked instance
    -- NOTE: This must be kept consistent with the dt.HistoryEvents custom data type
    SELECT
        H.[InstanceID],
        H.[ExecutionID],
        H.[SequenceNumber],
        H.[EventType],
        H.[Name],
        H.[RuntimeStatus],
        H.[TaskID],
        H.[Timestamp],
        H.[IsPlayed],
        H.[VisibleTime],
        P.[Reason],
        -- Optimization: Do not load the data payloads for these history events - they are not needed since they are never replayed
        (CASE WHEN [EventType] IN ('TaskScheduled', 'SubOrchestrationInstanceCreated') THEN NULL ELSE P.[Text] END) AS [PayloadText],
        [PayloadID],
        @parentInstanceID as [ParentInstanceID],
        @version as [Version],
        H.[TraceContext],
        @tags as [Tags]
    FROM History H WITH (INDEX (PK_History))
        LEFT OUTER JOIN Payloads P ON
            P.[TaskHub] = @TaskHub AND
            P.[InstanceID] = H.[InstanceID] AND
            P.[PayloadID] = H.[DataPayloadID]
    WHERE H.[TaskHub] = @TaskHub AND H.[InstanceID] = @instanceID
    ORDER BY H.[SequenceNumber] ASC

    COMMIT TRANSACTION
END
GO


CREATE OR ALTER PROCEDURE __SchemaNamePlaceholder__._CheckpointOrchestration
    @InstanceID varchar(100),
    @ExecutionID varchar(50),
    @RuntimeStatus varchar(30),
    @CustomStatusPayload varchar(MAX),
    @DeletedEvents MessageIDs READONLY,
    @NewHistoryEvents HistoryEvents READONLY,
    @NewOrchestrationEvents OrchestrationEvents READONLY,
    @NewTaskEvents TaskEvents READONLY,
    @KeepLocked bit = 0,
    @LockedBy varchar(100) = NULL,
    @NewLockExpiration datetime2 = NULL
AS
BEGIN
    -- Roll back the whole checkpoint on any error (e.g. duplicate-execution PK violation).
    SET XACT_ABORT ON

    BEGIN TRANSACTION

    DECLARE @TaskHub varchar(50) = __SchemaNamePlaceholder__.CurrentTaskHub()

    DECLARE @InputPayloadID uniqueidentifier
    DECLARE @CustomStatusPayloadID uniqueidentifier
    DECLARE @ExistingOutputPayloadID uniqueidentifier
    DECLARE @ExistingCustomStatusPayload varchar(MAX)
    DECLARE @ExistingExecutionID varchar(50)

    -- Check for an existing custom status payload for this instance. If one exists, compare it
    -- to the new one to know if we need to update the existing entry or not.
    -- At the same time, grab the execution ID so we can learn if this is a ContinueAsNew.
    SELECT TOP 1 
        @InputPayloadID = I.[InputPayloadID],
        @CustomStatusPayloadID = I.[CustomStatusPayloadID],
        @ExistingOutputPayloadID = I.[OutputPayloadID],
        @ExistingCustomStatusPayload = P.[Text],
        @ExistingExecutionID = I.[ExecutionID]
    FROM Payloads P RIGHT OUTER JOIN Instances I ON
        P.[TaskHub] = @TaskHub AND
        P.[InstanceID] = I.[InstanceID] AND
        P.[PayloadID] = I.[CustomStatusPayloadID]
    WHERE I.[TaskHub] = @TaskHub AND I.[InstanceID] = @InstanceID

    -- ContinueAsNew case: delete all existing runtime state (history and payloads), but be careful
    -- not to delete payloads of unprocessed state, like new events.
    DECLARE @IsContinueAsNew BIT = 0
    IF @ExistingExecutionID IS NOT NULL AND @ExistingExecutionID <> @ExecutionID
    BEGIN
        DECLARE @PayloadIDsToDelete TABLE ([PayloadID] uniqueidentifier NULL)
        INSERT INTO @PayloadIDsToDelete
        VALUES (@InputPayloadID), (@CustomStatusPayloadID), (@ExistingOutputPayloadID)

        DELETE FROM History
        OUTPUT DELETED.[DataPayloadID] INTO @PayloadIDsToDelete
        WHERE [TaskHub] = @TaskHub AND [InstanceID] = @InstanceID

        DELETE FROM Payloads
        WHERE
            [TaskHub] = @TaskHub AND
            [InstanceID] = @InstanceID AND
            [PayloadID] IN (SELECT [PayloadID] FROM @PayloadIDsToDelete)

        -- The existing payload got purged in the previous statement 
        SET @ExistingCustomStatusPayload = NULL
        SET @IsContinueAsNew = 1
    END

    -- Custom status case #1: Setting the custom status for the first time
    IF @ExistingCustomStatusPayload IS NULL AND @CustomStatusPayload IS NOT NULL
    BEGIN
        SET @CustomStatusPayloadID = NEWID()
        INSERT INTO Payloads ([TaskHub], [InstanceID], [PayloadID], [Text])
        VALUES (@TaskHub, @InstanceID, @CustomStatusPayloadID, @CustomStatusPayload)
    END

    -- Custom status case #2: Updating an existing custom status payload
    IF @ExistingCustomStatusPayload IS NOT NULL AND @ExistingCustomStatusPayload <> @CustomStatusPayload
    BEGIN
        UPDATE Payloads SET [Text] = @CustomStatusPayload WHERE 
            [TaskHub] = @TaskHub AND
            [InstanceID] = @InstanceID AND
            [PayloadID] = @CustomStatusPayloadID
    END

    -- Need to update the input payload ID if this is a ContinueAsNew
    IF @IsContinueAsNew = 1
    BEGIN
        SET @InputPayloadID = (
            SELECT TOP 1 [PayloadID]
            FROM @NewHistoryEvents
            WHERE [EventType] = 'ExecutionStarted'
            ORDER BY [SequenceNumber] DESC
        )
    END

    DECLARE @IsCompleted bit
    SET @IsCompleted = (CASE WHEN @RuntimeStatus IN ('Completed', 'Failed', 'Terminated') THEN 1 ELSE 0 END)

    -- The output payload will only exist when the orchestration has completed.
    -- Fetch its payload ID now so that we can update it in the Instances table further down.
    DECLARE @OutputPayloadID uniqueidentifier
    IF @IsCompleted = 1
    BEGIN
        SET @OutputPayloadID = (
            SELECT TOP 1 [PayloadID]
            FROM @NewHistoryEvents
            WHERE [EventType] = 'ExecutionCompleted' OR [EventType] = 'ExecutionTerminated'
            ORDER BY [SequenceNumber] DESC
        )
    END

    -- Insert data payloads into the Payloads table as a single statement.
    -- The [PayloadText] value will be NULL if there is no payload or if a payload is already known to exist in the DB.
    -- The [PayloadID] value might be set even if [PayloadText] and [Reason] are both NULL.
    -- This needs to be done before the UPDATE to Instances because the Instances table needs to reference the output payload.
    INSERT INTO Payloads ([TaskHub], [InstanceID], [PayloadID], [Text], [Reason])
        SELECT @TaskHub, [InstanceID], [PayloadID], [PayloadText], [Reason]
        FROM @NewHistoryEvents
        WHERE [PayloadText] IS NOT NULL OR [Reason] IS NOT NULL

    UPDATE Instances
    SET
        [ExecutionID] = @ExecutionID,
        [RuntimeStatus] = @RuntimeStatus,
        [LastUpdatedTime] = SYSUTCDATETIME(),
        [CompletedTime] = (CASE WHEN @IsCompleted = 1 THEN SYSUTCDATETIME() ELSE NULL END),
        -- Release the lock unless the caller asked to keep it for an extended session and the instance is not in a terminal state.
        [LockExpiration] = (CASE WHEN @KeepLocked = 1 AND @IsCompleted = 0 THEN @NewLockExpiration ELSE NULL END),
        [LockedBy]       = (CASE WHEN @KeepLocked = 1 AND @IsCompleted = 0 THEN @LockedBy          ELSE NULL END),
        [CustomStatusPayloadID] = @CustomStatusPayloadID,
        [InputPayloadID] = @InputPayloadID,
        [OutputPayloadID] = @OutputPayloadID
    FROM Instances
    WHERE
        [TaskHub] = @TaskHub
        AND [InstanceID] = @InstanceID
        -- When a lock owner is supplied (extended sessions), only write if we still own an unexpired lease.
        AND (@LockedBy IS NULL OR ([LockedBy] = @LockedBy AND [LockExpiration] IS NOT NULL AND [LockExpiration] > SYSUTCDATETIME()))

    IF @@ROWCOUNT = 0
    BEGIN
        ROLLBACK TRANSACTION;
        IF @LockedBy IS NOT NULL
            THROW 50003, 'Lock lost.', 1;
        ELSE
            THROW 50000, 'The instance does not exist.', 1;
    END
    -- External event messages can create new instances
    -- NOTE: There is a chance this could result in deadlocks if two 
    --       instances are sending events to each other at the same time
    INSERT INTO Instances (
        [TaskHub],
        [InstanceID],
        [ExecutionID],
        [Name],
        [Version],
        [RuntimeStatus],
        [TraceContext])
    SELECT DISTINCT
        @TaskHub,
        E.[InstanceID],
        NEWID(),
        SUBSTRING(E.[InstanceID], 2, CHARINDEX('@', E.[InstanceID], 2) - 2),
        '',
        'Pending',
        E.[TraceContext]
    FROM @NewOrchestrationEvents E
    WHERE LEFT(E.[InstanceID], 1) = '@'
        AND CHARINDEX('@', E.[InstanceID], 2) > 0
        AND NOT EXISTS (
            SELECT 1
            FROM Instances I
            WHERE [TaskHub] = @TaskHub AND I.[InstanceID] = E.[InstanceID])
    GROUP BY E.[InstanceID], E.[TraceContext]
    ORDER BY E.[InstanceID] ASC

    -- Create sub-orchestration instances
    INSERT INTO Instances (
        [TaskHub],
        [InstanceID],
        [ExecutionID],
        [Name],
        [Version],
        [ParentInstanceID],
        [RuntimeStatus],
        [TraceContext],
        [Tags])
    SELECT DISTINCT
        @TaskHub,
        E.[InstanceID],
        E.[ExecutionID],
        E.[Name],
        E.[Version],
        E.[ParentInstanceID],
        'Pending',
        E.[TraceContext],
        E.[Tags]
    FROM @NewOrchestrationEvents E
    WHERE E.[EventType] IN ('ExecutionStarted')
        AND NOT EXISTS (
            SELECT 1
            FROM Instances I
            WHERE [TaskHub] = @TaskHub AND I.[InstanceID] = E.[InstanceID])
    ORDER BY E.[InstanceID] ASC

    -- Insert new event data payloads into the Payloads table in batches.
    -- PayloadID values are provided by the caller only if a payload exists.
    INSERT INTO Payloads ([TaskHub], [InstanceID], [PayloadID], [Text], [Reason])
        SELECT @TaskHub, [InstanceID], [PayloadID], [PayloadText], [Reason]
        FROM @NewOrchestrationEvents
        WHERE [PayloadID] IS NOT NULL

    INSERT INTO Payloads ([TaskHub], [InstanceID], [PayloadID], [Text])
        SELECT @TaskHub, [InstanceID], [PayloadID], [PayloadText]
        FROM @NewTaskEvents
        WHERE [PayloadID] IS NOT NULL

    -- Insert the new events with references to their payloads, if applicable
    INSERT INTO NewEvents (
        [TaskHub],
        [InstanceID],
        [ExecutionID],
        [EventType],
        [Name],
        [RuntimeStatus],
        [VisibleTime],
        [TaskID],
        [TraceContext],
        [PayloadID]
    ) 
    SELECT 
        @TaskHub,
        [InstanceID],
        [ExecutionID],
        [EventType],
        [Name],
        [RuntimeStatus],
        [VisibleTime],
        [TaskID],
        [TraceContext],
        [PayloadID]
    FROM @NewOrchestrationEvents
    
    -- We return the list of deleted messages so that the caller can issue a 
    -- warning about missing messages
    DELETE E
    OUTPUT DELETED.InstanceID, DELETED.SequenceNumber
    FROM NewEvents E WITH (FORCESEEK(PK_NewEvents(TaskHub, InstanceID, SequenceNumber)))
        INNER JOIN @DeletedEvents D ON 
            D.InstanceID = E.InstanceID AND
            D.SequenceNumber = E.SequenceNumber AND
            E.TaskHub = @TaskHub

    -- IMPORTANT: This insert is expected to fail with a primary key constraint violation in a
    --            split-brain situation where two instances try to execute the same orchestration
    --            at the same time. The SDK will check for this exact error condition.
    INSERT INTO History (
        [TaskHub],
        [InstanceID],
        [ExecutionID],
        [SequenceNumber],
        [EventType],
        [TaskID],
        [Timestamp],
        [IsPlayed],
        [Name],
        [RuntimeStatus],
        [VisibleTime],
        [TraceContext],
        [DataPayloadID])
    SELECT
        @TaskHub,
        H.[InstanceID],
        H.[ExecutionID],
        H.[SequenceNumber],
        H.[EventType],
        H.[TaskID],
        H.[Timestamp],
        H.[IsPlayed],
        H.[Name],
        H.[RuntimeStatus],
        H.[VisibleTime],
        H.[TraceContext],
        H.[PayloadID]
    FROM @NewHistoryEvents H

    -- TaskScheduled events
    INSERT INTO NewTasks (
        [TaskHub],
        [InstanceID],
        [ExecutionID],
        [Name],
        [TaskID],
        [VisibleTime],
        [LockedBy],
        [LockExpiration],
        [PayloadID],
        [Version],
        [TraceContext],
        [Tags]
    )
    OUTPUT
        INSERTED.[SequenceNumber],
        INSERTED.[TaskID]
    SELECT 
        @TaskHub,
        [InstanceID],
        [ExecutionID],
        [Name],
        [TaskID],
        [VisibleTime],
        [LockedBy],
        [LockExpiration],
        [PayloadID],
        [Version],
        [TraceContext],
        [Tags]
    FROM @NewTaskEvents

    COMMIT TRANSACTION
END
GO


CREATE OR ALTER PROCEDURE __SchemaNamePlaceholder__._DiscardEventsAndUnlockInstance
    @InstanceID varchar(100),
    @DeletedEvents MessageIDs READONLY
AS
BEGIN
    DECLARE @taskHub varchar(50) = __SchemaNamePlaceholder__.CurrentTaskHub()

    -- We return the list of deleted messages so that the caller can issue a 
    -- warning about missing messages
    DELETE E
    OUTPUT DELETED.InstanceID, DELETED.SequenceNumber
    FROM NewEvents E WITH (FORCESEEK(PK_NewEvents(TaskHub, InstanceID, SequenceNumber)))
        INNER JOIN @DeletedEvents D ON 
            D.InstanceID = E.InstanceID AND
            D.SequenceNumber = E.SequenceNumber AND
            E.TaskHub = @taskHub

    -- Release the lock on this instance
    UPDATE Instances SET [LastUpdatedTime] = SYSUTCDATETIME(), [LockExpiration] = NULL
    WHERE [TaskHub] = @taskHub and [InstanceID] = @InstanceID
END
GO


CREATE OR ALTER PROCEDURE __SchemaNamePlaceholder__._AddOrchestrationEvents
    @NewOrchestrationEvents OrchestrationEvents READONLY 
AS
BEGIN
    BEGIN TRANSACTION

    -- *** IMPORTANT ***
    -- To prevent deadlocks, it is important to maintain consistent table access
    -- order across all stored procedures that execute within a transaction.
    -- Table order for this sproc: Payloads --> NewEvents

    DECLARE @TaskHub varchar(50) = __SchemaNamePlaceholder__.CurrentTaskHub()
    
    -- External event messages can create new instances
    -- NOTE: There is a chance this could result in deadlocks if two 
    --       instances are sending events to each other at the same time
    BEGIN TRY
        INSERT INTO Instances (
            [TaskHub],
            [InstanceID],
            [ExecutionID],
            [Name],
            [Version],
            [RuntimeStatus],
            [TraceContext])
        SELECT DISTINCT
            @TaskHub,
            E.[InstanceID],
            NEWID(),
            SUBSTRING(E.[InstanceID], 2, CHARINDEX('@', E.[InstanceID], 2) - 2),
            '',
            'Pending',
            E.[TraceContext]
        FROM @NewOrchestrationEvents E
        WHERE NOT EXISTS (
            SELECT 1
            FROM Instances I
            WHERE [TaskHub] = @TaskHub AND I.[InstanceID] = E.[InstanceID])
        GROUP BY E.[InstanceID], E.[TraceContext]
        ORDER BY E.[InstanceID] ASC
    END TRY
    BEGIN CATCH
        -- Ignore PK violations here, which can happen when multiple clients
        -- try to add messages at the same time for the same instance
        IF ERROR_NUMBER() <> 2627  -- 2627 is PK violation
        BEGIN
          ROLLBACK TRANSACTION;
          THROW;
        END
    END CATCH

    -- Insert new event data payloads into the Payloads table in batches.
    -- PayloadID values are provided by the caller only if a payload exists.
    INSERT INTO Payloads ([TaskHub], [InstanceID], [PayloadID], [Text], [Reason])
        SELECT @TaskHub, [InstanceID], [PayloadID], [PayloadText], [Reason]
        FROM @NewOrchestrationEvents
        WHERE [PayloadID] IS NOT NULL

    -- Insert the new events with references to their payloads, if applicable
    INSERT INTO NewEvents (
        [TaskHub],
        [InstanceID],
        [ExecutionID],
        [EventType],
        [Name],
        [RuntimeStatus],
        [VisibleTime],
        [TaskID],
        [TraceContext],
        [PayloadID]
    ) 
    SELECT 
        @TaskHub,
        [InstanceID],
        [ExecutionID],
        [EventType],
        [Name],
        [RuntimeStatus],
        [VisibleTime],
        [TaskID],
        [TraceContext],
        [PayloadID]
    FROM @NewOrchestrationEvents

    COMMIT TRANSACTION
END
GO

CREATE OR ALTER PROCEDURE __SchemaNamePlaceholder__.QuerySingleOrchestration
    @InstanceID varchar(100),
    @ExecutionID varchar(50) = NULL,
    @FetchInput bit = 1,
    @FetchOutput bit = 1
AS
BEGIN
    DECLARE @TaskHub varchar(50) = __SchemaNamePlaceholder__.CurrentTaskHub()

    SELECT TOP 1
        I.[InstanceID],
        I.[ExecutionID],
        I.[Name],
        I.[Version],
        I.[CreatedTime],
        I.[LastUpdatedTime],
        I.[CompletedTime],
        I.[RuntimeStatus],
        I.[ParentInstanceID],
        (SELECT TOP 1 [Text] FROM Payloads P WHERE
            P.[TaskHub] = @TaskHub AND
            P.[InstanceID] = I.[InstanceID] AND
            P.[PayloadID] = I.[CustomStatusPayloadID]) AS [CustomStatusText],
        CASE WHEN @FetchInput = 1 THEN (SELECT TOP 1 [Text] FROM Payloads P WHERE
            P.[TaskHub] = @TaskHub AND
            P.[InstanceID] = I.[InstanceID] AND
            P.[PayloadID] = I.[InputPayloadID]) ELSE NULL END AS [InputText],
        CASE WHEN @FetchOutput = 1 THEN (SELECT TOP 1 [Text] FROM Payloads P WHERE
            P.[TaskHub] = @TaskHub AND
            P.[InstanceID] = I.[InstanceID] AND
            P.[PayloadID] = I.[OutputPayloadID]) ELSE NULL END AS [OutputText],
        I.[TraceContext],
        I.[Tags]
    FROM Instances I
    WHERE
        I.[TaskHub] = @TaskHub AND
        I.[InstanceID] = @InstanceID AND
        (@ExecutionID IS NULL OR @ExecutionID = I.ExecutionID)
END
GO


CREATE OR ALTER PROCEDURE __SchemaNamePlaceholder__._QueryManyOrchestrations
    @PageSize smallint = 100,
    @PageNumber int = 0,
    @FetchInput bit = 1,
    @FetchOutput bit = 1,
    @CreatedTimeFrom datetime2 = NULL,
    @CreatedTimeTo datetime2 = NULL,
    @RuntimeStatusFilter varchar(200) = NULL,
    @InstanceIDPrefix varchar(100) = NULL,
    @ExcludeSubOrchestrations bit = 0
AS
BEGIN
    DECLARE @TaskHub varchar(50) = __SchemaNamePlaceholder__.CurrentTaskHub()

    SELECT
        I.[InstanceID],
        I.[ExecutionID],
        I.[Name],
        I.[Version],
        I.[CreatedTime],
        I.[LastUpdatedTime],
        I.[CompletedTime],
        I.[RuntimeStatus],
        I.[ParentInstanceID],
        (SELECT TOP 1 [Text] FROM Payloads P WHERE
            P.[TaskHub] = @TaskHub AND
            P.[InstanceID] = I.[InstanceID] AND
            P.[PayloadID] = I.[CustomStatusPayloadID]) AS [CustomStatusText],
        CASE WHEN @FetchInput = 1 THEN (SELECT TOP 1 [Text] FROM Payloads P WHERE
            P.[TaskHub] = @TaskHub AND
            P.[InstanceID] = I.[InstanceID] AND
            P.[PayloadID] = I.[InputPayloadID]) ELSE NULL END AS [InputText],
        CASE WHEN @FetchOutput = 1 THEN (SELECT TOP 1 [Text] FROM Payloads P WHERE
            P.[TaskHub] = @TaskHub AND
            P.[InstanceID] = I.[InstanceID] AND
            P.[PayloadID] = I.[OutputPayloadID]) ELSE NULL END AS [OutputText],
        I.[TraceContext],
        I.[Tags]
    FROM
        Instances I
    WHERE
        I.[TaskHub] = @TaskHub AND
        (@CreatedTimeFrom IS NULL OR I.[CreatedTime] >= @CreatedTimeFrom) AND
        (@CreatedTimeTo IS NULL OR I.[CreatedTime] <= @CreatedTimeTo) AND
        (@RuntimeStatusFilter IS NULL OR I.[RuntimeStatus] IN (SELECT [value] FROM string_split(@RuntimeStatusFilter, ','))) AND
        (@InstanceIDPrefix IS NULL OR I.[InstanceID] LIKE @InstanceIDPrefix + '%') AND
        (@ExcludeSubOrchestrations = 0 OR I.ParentInstanceID IS NULL)
    ORDER BY
        I.[CreatedTime] OFFSET (@PageNumber * @PageSize) ROWS FETCH NEXT @PageSize ROWS ONLY
END
GO


CREATE OR ALTER PROCEDURE __SchemaNamePlaceholder__._LockNextTask
    @LockedBy varchar(100),
    @LockExpiration datetime2
AS
BEGIN
    DECLARE @TaskHub varchar(50) = __SchemaNamePlaceholder__.CurrentTaskHub()
    DECLARE @now datetime2 = SYSUTCDATETIME()

    DECLARE @SequenceNumber bigint

    BEGIN TRANSACTION
    -- *** IMPORTANT ***
    -- To prevent deadlocks, it is important to maintain consistent table access
    -- order across all stored procedures that execute within a transaction.
    -- Table order for this sproc: NewTasks --> Payloads

    -- Update (lock) and return a single row.
    -- The PK_NewTasks hint is specified to help ensure in-order selection.
    -- TODO: Filter out tasks for instances that are in a non-running state (suspended, etc.)
    UPDATE TOP (1) NewTasks WITH (READPAST)
    SET
        @SequenceNumber = [SequenceNumber],
        [LockedBy] = @LockedBy,
	    [LockExpiration] = @LockExpiration,
        [DequeueCount] = [DequeueCount] + 1
    FROM
        NewTasks WITH (INDEX (PK_NewTasks))
    WHERE
        [TaskHub] = @TaskHub AND
	    ([LockExpiration] IS NULL OR [LockExpiration] < @now) AND
        ([VisibleTime] IS NULL OR [VisibleTime] < @now)

    SELECT TOP (1)
        [SequenceNumber],
        [InstanceID],
        [ExecutionID],
        [Name],
        'TaskScheduled' AS [EventType],
        [TaskID],
        [VisibleTime],
        [Timestamp],
        [DequeueCount],
        [Version],
        (SELECT TOP 1 [Text] FROM Payloads P WHERE
            P.[TaskHub] = @TaskHub AND
            P.[InstanceID] = N.[InstanceID] AND
            P.[PayloadID] = N.[PayloadID]) AS [PayloadText],
        DATEDIFF(SECOND, [Timestamp], @now) AS [WaitTime],
        [TraceContext],
        [Tags]
    FROM NewTasks N
    WHERE [TaskHub] = @TaskHub AND [SequenceNumber] = @SequenceNumber

    COMMIT TRANSACTION
END
GO


CREATE OR ALTER PROCEDURE __SchemaNamePlaceholder__._RenewOrchestrationLocks
    @InstanceID varchar(100),
    @LockExpiration datetime2,
    @LockedBy varchar(100) = NULL
AS
BEGIN
    DECLARE @TaskHub varchar(50) = __SchemaNamePlaceholder__.CurrentTaskHub()

    UPDATE Instances
    SET [LockExpiration] = @LockExpiration
    WHERE
        [TaskHub] = @TaskHub
        AND [InstanceID] = @InstanceID
        -- When a lock owner is supplied (extended sessions), only renew a lease we still own and
        -- that has not yet expired. This prevents a stale session from resurrecting a lost lease.
        AND (@LockedBy IS NULL OR ([LockedBy] = @LockedBy AND [LockExpiration] IS NOT NULL AND [LockExpiration] > SYSUTCDATETIME()))

    IF @LockedBy IS NOT NULL AND @@ROWCOUNT = 0
        THROW 50003, 'Lock lost.', 1;
END
GO


-- Used by extended sessions to fetch any new events for an already-locked
-- instance without going through the normal lock-acquisition flow.
CREATE OR ALTER PROCEDURE __SchemaNamePlaceholder__._FetchOrchestrationMessages
    @InstanceID varchar(100),
    @LockedBy varchar(100),
    @LockExpiration datetime2,
    @BatchSize int
AS
BEGIN
    DECLARE @now datetime2 = SYSUTCDATETIME()
    DECLARE @TaskHub varchar(50) = __SchemaNamePlaceholder__.CurrentTaskHub()
    DECLARE @parentInstanceID varchar(100)
    DECLARE @version varchar(100)
    DECLARE @runtimeStatus varchar(30)
    DECLARE @tags varchar(8000)

    UPDATE Instances
    SET
        [LockExpiration] = @LockExpiration,
        @parentInstanceID = [ParentInstanceID],
        @version = [Version],
        @runtimeStatus = [RuntimeStatus],
        @tags = [Tags]
    WHERE
        [TaskHub] = @TaskHub
        AND [InstanceID] = @InstanceID
        AND [LockedBy] = @LockedBy
        AND [LockExpiration] IS NOT NULL
        AND [LockExpiration] > @now

    IF @@ROWCOUNT = 0
        THROW 50003, 'Lock lost.', 1;

    IF @runtimeStatus IN ('Completed', 'Failed', 'Terminated')
        RETURN

    -- Same column shape as the first result-set of _LockNextOrchestration
    SELECT TOP (@BatchSize)
        N.[SequenceNumber],
        N.[Timestamp],
        N.[VisibleTime],
        N.[DequeueCount],
        N.[InstanceID],
        N.[ExecutionID],
        N.[EventType],
        N.[Name],
        N.[RuntimeStatus],
        N.[TaskID],
        P.[Reason],
        P.[Text] AS [PayloadText],
        P.[PayloadID],
        DATEDIFF(SECOND, [Timestamp], @now) AS [WaitTime],
        @parentInstanceID as [ParentInstanceID],
        @version as [Version],
        N.[TraceContext],
        @tags as [Tags]
    FROM NewEvents N
        LEFT OUTER JOIN __SchemaNamePlaceholder__.[Payloads] P ON
            P.[TaskHub] = @TaskHub AND
            P.[InstanceID] = N.[InstanceID] AND
            P.[PayloadID] = N.[PayloadID]
    WHERE
        N.[TaskHub] = @TaskHub AND
        N.[InstanceID] = @InstanceID AND
        (N.[VisibleTime] IS NULL OR N.[VisibleTime] < @now)
    ORDER BY N.[SequenceNumber] ASC
END
GO


-- Releases an instance lock that was kept across an extended session.
CREATE OR ALTER PROCEDURE __SchemaNamePlaceholder__._ReleaseOrchestrationLock
    @InstanceID varchar(100),
    @LockedBy varchar(100)
AS
BEGIN
    DECLARE @TaskHub varchar(50) = __SchemaNamePlaceholder__.CurrentTaskHub()

    UPDATE Instances
    SET [LockExpiration] = NULL, [LockedBy] = NULL
    WHERE
        [TaskHub] = @TaskHub
        AND [InstanceID] = @InstanceID
        AND [LockedBy] = @LockedBy
END
GO


CREATE OR ALTER PROCEDURE __SchemaNamePlaceholder__._RenewTaskLocks
    @RenewingTasks MessageIDs READONLY,
    @LockExpiration datetime2
AS
BEGIN
    DECLARE @TaskHub varchar(50) = __SchemaNamePlaceholder__.CurrentTaskHub()

    UPDATE N
    SET [LockExpiration] = @LockExpiration
    FROM NewTasks N INNER JOIN @RenewingTasks C ON
        C.[SequenceNumber] = N.[SequenceNumber] AND
        N.[TaskHub] = @TaskHub
END
GO


CREATE OR ALTER PROCEDURE __SchemaNamePlaceholder__._CompleteTasks
    @CompletedTasks MessageIDs READONLY,
    @Results TaskEvents READONLY
AS
BEGIN
    DECLARE @TaskHub varchar(50) = __SchemaNamePlaceholder__.CurrentTaskHub()

    BEGIN TRANSACTION

    /* Ensure the instance exists and is running before attempting to handle task results.
       We need to do this first and hold the lock to avoid race conditions and deadlocks with other operations. */
    DECLARE @existingInstanceID varchar(100)

    SELECT @existingInstanceID = R.[InstanceID]
    FROM Instances I WITH (HOLDLOCK)
        INNER JOIN @Results R ON 
            I.[TaskHub] = @TaskHub AND
            I.[InstanceID] = R.[InstanceID] AND 
            I.[ExecutionID] = R.[ExecutionID] AND
            I.[RuntimeStatus] IN ('Running', 'Suspended')
    
    -- If we find the instance, save the result to the [NewEvents] table.
    IF @existingInstanceID IS NOT NULL
    BEGIN
        -- Insert new event data payloads into the Payloads table in batches.
        -- PayloadID values are provided by the caller only if a payload exists.
        INSERT INTO Payloads ([TaskHub], [InstanceID], [PayloadID], [Text], [Reason])
            SELECT @TaskHub, [InstanceID], [PayloadID], [PayloadText], [Reason]
            FROM @Results
            WHERE [PayloadID] IS NOT NULL

        INSERT INTO NewEvents (
            [TaskHub],
            [InstanceID],
            [ExecutionID],
            [Name],
            [EventType],
            [TaskID],
            [VisibleTime],
            [PayloadID]
        ) 
        SELECT
            @TaskHub,
            R.[InstanceID],
            R.[ExecutionID],
            R.[Name],
            R.[EventType],
            R.[TaskID],
            R.[VisibleTime],
            R.[PayloadID]
        FROM @Results R
    END

    DECLARE @payloadsToDelete TABLE ([PayloadID] uniqueidentifier NULL)

    -- We return the list of deleted messages so that the caller can issue a 
    -- warning about missing messages
    DELETE N
    OUTPUT DELETED.[PayloadID] INTO @payloadsToDelete
    OUTPUT DELETED.[SequenceNumber]
    FROM NewTasks N WITH (FORCESEEK(PK_NewTasks(TaskHub, SequenceNumber)))
        INNER JOIN @CompletedTasks C ON
            C.[SequenceNumber] = N.[SequenceNumber] AND
            N.[TaskHub] = @TaskHub

    -- If we fail to delete the messages then we must abort the transaction.
    -- This can happen if the message was completed by another worker, in which
    -- case we don't want any of the side-effects to persist.
    IF @@ROWCOUNT <> (SELECT COUNT(*) FROM @CompletedTasks)
    BEGIN
        ROLLBACK TRANSACTION;
        THROW 50002, N'Failed to delete the completed task events(s). They may have been deleted by another worker, in which case the current execution is likely a duplicate. Any results or pending side-effects of this task activity execution will be discarded.', 1;
    END
    COMMIT TRANSACTION
END
GO


CREATE OR ALTER PROCEDURE __SchemaNamePlaceholder__._GetVersions
AS
BEGIN
    SELECT SemanticVersion, UpgradeTime
    FROM Versions
    ORDER BY UpgradeTime DESC
END
GO


CREATE OR ALTER PROCEDURE __SchemaNamePlaceholder__._UpdateVersion
    @SemanticVersion varchar(100) = NULL,
    @RegisterTaskHubUsers bit = 0
AS
BEGIN
    DECLARE @cutoff datetime
    IF @RegisterTaskHubUsers = 1
    BEGIN
        IF ISNULL(IS_ROLEMEMBER('db_owner'), 0) = 0
            THROW 50000, 'Run task hub user registration as db_owner.', 1;
        IF EXISTS (SELECT 1 FROM GlobalSettings WHERE [Name] = 'TaskHubIdentity:UsersComplete') RETURN
        SELECT @cutoff = CONVERT(datetime, [Value]) FROM GlobalSettings WHERE [Name] = 'TaskHubIdentity:Cutoff'
    END
    ELSE IF @SemanticVersion IS NULL
        THROW 50000, 'A semantic version is required to record a schema upgrade.', 1;
    -- Initialize once, inside the schema upgrade transaction.
    ELSE IF NOT EXISTS (SELECT 1 FROM GlobalSettings WHERE [Name] = 'TaskHubIdentity:Cutoff')
    BEGIN
        -- A fresh schema has no legacy users. Store a NULL cutoff so later upgrades leave it that way.
        IF EXISTS (SELECT 1 FROM Versions)
        BEGIN
            -- Catalog creation dates are server-local datetime, not UTC.
            SET @cutoff = GETDATE()

            -- Preserve which old hub names had work for group-only callers and users with hidden catalog rows.
            -- TaskHub leads each primary key. Keep the next hub from each table so we can skip all rows for a hub in one seek.
            DECLARE @instancesHub varchar(50) = (SELECT MIN([TaskHub]) FROM Instances)
            DECLARE @historyHub varchar(50) = (SELECT MIN([TaskHub]) FROM History)
            DECLARE @newEventsHub varchar(50) = (SELECT MIN([TaskHub]) FROM NewEvents)
            DECLARE @newTasksHub varchar(50) = (SELECT MIN([TaskHub]) FROM NewTasks)
            DECLARE @payloadsHub varchar(50) = (SELECT MIN([TaskHub]) FROM Payloads)
            DECLARE @hub varchar(50)

            WHILE 1 = 1
            BEGIN
                SELECT @hub = MIN(H.[TaskHub])
                FROM (VALUES (@instancesHub), (@historyHub), (@newEventsHub), (@newTasksHub), (@payloadsHub)) H([TaskHub])
                WHERE H.[TaskHub] IS NOT NULL
                IF @hub IS NULL BREAK

                INSERT INTO GlobalSettings ([Name], [Value]) VALUES ('TaskHubIdentity:LegacyGroup:' + @hub, CAST(1 AS bit))

                -- Record a shared hub only once, then advance every table that contributed it.
                IF @instancesHub = @hub
                    SET @instancesHub = (SELECT MIN([TaskHub]) FROM Instances WHERE [TaskHub] > @instancesHub)
                IF @historyHub = @hub
                    SET @historyHub = (SELECT MIN([TaskHub]) FROM History WHERE [TaskHub] > @historyHub)
                IF @newEventsHub = @hub
                    SET @newEventsHub = (SELECT MIN([TaskHub]) FROM NewEvents WHERE [TaskHub] > @newEventsHub)
                IF @newTasksHub = @hub
                    SET @newTasksHub = (SELECT MIN([TaskHub]) FROM NewTasks WHERE [TaskHub] > @newTasksHub)
                IF @payloadsHub = @hub
                    SET @payloadsHub = (SELECT MIN([TaskHub]) FROM Payloads WHERE [TaskHub] > @payloadsHub)
            END
        END
        INSERT INTO GlobalSettings ([Name], [Value]) VALUES ('TaskHubIdentity:Cutoff', @cutoff)
    END

    IF @cutoff IS NOT NULL
    BEGIN
        -- A database-wide grant can still be overridden by a DENY on an individual user.
        DECLARE @canSeeAllUsers bit = CASE WHEN HAS_PERMS_BY_NAME(DB_NAME(), 'DATABASE', 'VIEW DEFINITION') = 1
            AND NOT EXISTS (SELECT 1 FROM sys.database_permissions D
                WHERE D.class = 4 AND D.state = 'D' AND D.grantee_principal_id IN (SELECT principal_id FROM sys.user_token)
                    AND NOT EXISTS (SELECT 1 FROM sys.database_principals P WHERE P.principal_id = D.major_id))
            THEN 1 ELSE 0 END
        IF @RegisterTaskHubUsers = 1 AND @canSeeAllUsers = 0
            THROW 50000, 'This account cannot see every database user. Run task hub user registration as dbo.', 1;

        -- Publish the SIDs and completeness marker together so a partial list is never mistaken for a complete one.
        INSERT INTO GlobalSettings ([Name], [Value])
        SELECT S.[Name], CAST(1 AS bit)
        FROM (
            SELECT 'TaskHubIdentity:User:' + CONVERT(varchar(170), P.sid, 2) AS [Name]
            FROM sys.database_principals P
            CROSS APPLY (VALUES (CONVERT(varchar(150), P.name COLLATE DATABASE_DEFAULT))) U(LegacyName)
            WHERE P.type <> 'R' AND P.principal_id <> 1 AND P.sid IS NOT NULL AND P.create_date < @cutoff
                -- On explicit registration, only add users whose legacy hubs actually had work. If they didn't,
                -- then CurrenTaskHub() would already have given them a new hub name, so we want to keep mapping them
                -- to the new hub. Adding them would instead revert them to the legacy hub even when the new hub may
                -- already have work.
                AND (@RegisterTaskHubUsers = 0 OR EXISTS (SELECT 1 FROM GlobalSettings
                    WHERE [Name] = 'TaskHubIdentity:LegacyGroup:' + CASE WHEN LEN(U.LegacyName) > 50
                        THEN CONVERT(varchar(16), U.LegacyName) + '__' + CONVERT(varchar(32), HASHBYTES('MD5', U.LegacyName), 2)
                        ELSE CONVERT(varchar(50), U.LegacyName) END))
            UNION SELECT 'TaskHubIdentity:UsersComplete' WHERE @canSeeAllUsers = 1
        ) S
        WHERE NOT EXISTS (SELECT 1 FROM GlobalSettings G WITH (UPDLOCK, HOLDLOCK) WHERE G.[Name] = S.[Name])
    END

    IF @RegisterTaskHubUsers = 0
        -- Duplicates are ignored (per the schema definition of dt.Versions)
        INSERT INTO Versions (SemanticVersion) VALUES (@SemanticVersion)
END
GO


CREATE OR ALTER PROCEDURE __SchemaNamePlaceholder__._RewindInstance
    @InstanceID varchar(100),
    @Reason varchar(max) = NULL
AS
BEGIN
    BEGIN TRANSACTION

    EXEC __SchemaNamePlaceholder__._RewindInstanceRecursive @InstanceID, @Reason

    COMMIT TRANSACTION
END
GO


CREATE OR ALTER PROCEDURE __SchemaNamePlaceholder__._RewindInstanceRecursive
    @InstanceID varchar(100),
    @Reason varchar(max) = NULL
AS
BEGIN
    DECLARE @TaskHub varchar(50) = __SchemaNamePlaceholder__.CurrentTaskHub()

    -- *** IMPORTANT ***
    -- To prevent deadlocks, it is important to maintain consistent table access
    -- order across all stored procedures that execute within a transaction.
    -- Table order for this sproc: Instances --> (History --> Payloads --> History), NewEvents)  

    DECLARE @existingStatus varchar(30)
    DECLARE @executionID varchar(50)
    
    SELECT TOP 1 @existingStatus = existing.[RuntimeStatus], @executionID = existing.[ExecutionID]
    FROM Instances existing WITH (HOLDLOCK)
    WHERE [TaskHub] = @TaskHub AND [InstanceID] = @InstanceID

    -- Instance IDs can be overwritten only if the orchestration is in a terminal state
    IF @existingStatus NOT IN ('Failed')
    BEGIN
        DECLARE @msg nvarchar(4000) = FORMATMESSAGE('Cannot rewind instance with ID ''%s'' because it is not in a ''Failed'' state, but in ''%s'' state.', @InstanceID, @existingStatus);
        THROW 50001, @msg, 1;
    END
    
    DECLARE @eventsInFailure TABLE (
        [SequenceNumber] bigint NULL,
        [EventType] varchar(40) NULL,
        [TaskID] int NULL,
        [DataPayloadID] uniqueidentifier NULL)
    
    -- Save all events related to failures (ie TaskScheduled/TaskFailed and SubOrchestrationInstanceStarted/SubOrchestrationInstanceFailed couples)
    INSERT INTO @eventsInFailure
    SELECT h.[SequenceNumber], h.[EventType], h.[TaskID], h.[DataPayloadID]
    FROM History h
    WHERE h.[TaskHub] = @TaskHub
      AND h.[InstanceID] = @InstanceID
      AND (h.[EventType] IN ('TaskFailed', 'SubOrchestrationInstanceFailed') OR (h.[EventType] IN ('TaskScheduled', 'SubOrchestrationInstanceStarted') AND EXISTS (
        SELECT 1
        FROM History f
        WHERE f.[TaskHub] = @TaskHub 
          AND f.[InstanceID] = @InstanceID
          AND f.[TaskID] = h.[TaskID]
          AND f.[EventType] = CASE WHEN h.[EventType] = 'TaskScheduled' THEN 'TaskFailed' ELSE 'SubOrchestrationInstanceFailed' END)))

    -- Mark all events related to failure as rewound
    -- This first batch is for all events that have corresponding records in the Payloads table already
    UPDATE Payloads
    SET [Reason] = CONCAT('Rewound: ', ef.[EventType])
    FROM Payloads p
    JOIN @eventsInFailure ef ON p.[PayloadID] = ef.[DataPayloadID]
    WHERE [TaskHub] = @TaskHub
      AND [InstanceID] = @InstanceID
      AND [SequenceNumber] IN (SELECT [SequenceNumber] FROM @eventsInFailure WHERE [DataPayloadID] IS NOT NULL AND [EventType] IN ('TaskScheduled', 'SubOrchestrationInstanceCreated'))

    -- Next, insert new rows into the Payloads table for the rewound events that DON'T already have Payloads
    DECLARE @sequenceNumber bigint
    DECLARE @eventType varchar(40)
    DECLARE @payloadId uniqueidentifier
    DECLARE sequenceNumberCursor CURSOR LOCAL FOR
        SELECT [SequenceNumber], [EventType]
        FROM @eventsInFailure
        WHERE [DataPayloadID] IS NULL

    OPEN sequenceNumberCursor 
    FETCH NEXT FROM sequenceNumberCursor INTO @sequenceNumber, @eventType

    WHILE @@FETCH_STATUS = 0 BEGIN
        SET @payloadId = NEWID()
        INSERT INTO Payloads (
            [TaskHub],
            [InstanceID],
            [PayloadID],
            [Reason]
        )
        VALUES (@TaskHub, @InstanceID, @payloadId, CONCAT('Rewound: ', @eventType))
        FETCH NEXT FROM sequenceNumberCursor INTO @sequenceNumber, @eventType
    END
    CLOSE sequenceNumberCursor
    DEALLOCATE sequenceNumberCursor

    -- Transform all events related to failure to GenericEvents, except for SubOrchestrationInstanceStarted that can be kept
    UPDATE History
    SET [EventType] = 'GenericEvent'
    WHERE [TaskHub] = @TaskHub AND [InstanceID] = @InstanceID
      AND ([SequenceNumber] IN (SELECT [SequenceNumber]
                                FROM @eventsInFailure WHERE [EventType] <> 'SubOrchestrationInstanceStarted')
           OR [RuntimeStatus] = 'Failed')

    -- Enumerate instances of sub orchestrations related to SubOrchestrationInstanceFailed events and rewing them recursively
    DECLARE @subOrchestrationInstanceID varchar(100)
    DECLARE subOrchestrationCursor CURSOR LOCAL FOR
        SELECT i.[InstanceID]
        FROM Instances i
          JOIN History h ON i.[TaskHub] = h.[TaskHub] AND i.[InstanceID] = h.[InstanceID]
          JOIN @eventsInFailure e ON e.[TaskID] = h.[TaskID]
        WHERE i.[ParentInstanceID] = @InstanceID 
          AND h.[EventType] = 'ExecutionStarted'
          AND e.[EventType] = 'SubOrchestrationInstanceFailed'


    OPEN subOrchestrationCursor 
    FETCH NEXT FROM subOrchestrationCursor INTO @subOrchestrationInstanceID

    WHILE @@FETCH_STATUS = 0 BEGIN
        -- Call rewind recursively on the failing suborchestrations
        EXECUTE __SchemaNamePlaceholder__._RewindInstanceRecursive @subOrchestrationInstanceID, @Reason
        FETCH NEXT FROM subOrchestrationCursor INTO @subOrchestrationInstanceID
    END
    CLOSE subOrchestrationCursor
    DEALLOCATE subOrchestrationCursor

    -- Insert a line in NewEvents to ensure orchestration will start
    SET @payloadId = NEWID()
    INSERT INTO Payloads (
        [TaskHub],
        [InstanceID],
        [PayloadID],
        [Text]
    )
    VALUES (@TaskHub, @InstanceID, @payloadId, @Reason)
    INSERT INTO NewEvents (
        [TaskHub],
        [InstanceID],
        [ExecutionID],
        [EventType],
        [PayloadID]
    ) 
    VALUES(
        @TaskHub,
        @InstanceID,
        @executionID,
        'GenericEvent',
        @payloadId)

    -- Set orchestration status to Pending
    UPDATE Instances
    SET [RuntimeStatus] = 'Pending', [LastUpdatedTime] = SYSUTCDATETIME()
    WHERE [TaskHub] = @TaskHub AND [InstanceID] = @InstanceID
END
GO