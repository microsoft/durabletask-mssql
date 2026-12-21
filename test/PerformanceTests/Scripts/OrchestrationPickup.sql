-- Run on an isolated, empty database initialized by the provider, once per version.
-- Requires permission to recompile the pickup procedure and read sys.dm_exec_procedure_stats.
-- All 100 calls must claim a different instance; seeding and verification are not timed.
SET NOCOUNT ON;
SET XACT_ABORT ON;
DECLARE @compileWithHintFirst bit = 0; -- Set to 1 to check the opposite plan-cache order.

IF EXISTS (SELECT 1 FROM dt.Instances) OR EXISTS (SELECT 1 FROM dt.NewEvents)
    THROW 50000, 'Run this benchmark on an empty test database.', 1;

BEGIN TRY
    BEGIN TRANSACTION;
    DECLARE @hub varchar(50) = dt.CurrentTaskHub(), @lease datetime2 = DATEADD(hour, 1, SYSUTCDATETIME());
    ;WITH Numbers AS (
        SELECT TOP (105000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n
        FROM sys.all_objects a CROSS JOIN sys.all_objects b
    )
    INSERT dt.Instances (TaskHub, InstanceID, Name, RuntimeStatus, LockExpiration)
    SELECT @hub, RIGHT('000000' + CONVERT(varchar(6), n), 6), 'Benchmark',
        CASE WHEN n <= 100000 THEN 'Completed' ELSE 'Pending' END,
        CASE WHEN n BETWEEN 100001 AND 104900 THEN @lease END
    FROM Numbers;

    INSERT dt.NewEvents (TaskHub, InstanceID, EventType)
    SELECT TaskHub, InstanceID, 'ExecutionStarted' FROM dt.Instances WHERE RuntimeStatus = 'Pending';
    UPDATE STATISTICS dt.Instances WITH FULLSCAN;
    UPDATE STATISTICS dt.NewEvents WITH FULLSCAN;

    DECLARE @proc int = OBJECT_ID('dt._LockNextOrchestration');
    DECLARE @supportsSweep bit = CASE WHEN EXISTS
        (SELECT 1 FROM sys.parameters WHERE object_id = @proc AND name = '@SweepEndInstanceID') THEN 1 ELSE 0 END;
    -- No events are enqueued during the measured run, so the first pass end stays valid.
    DECLARE @end varchar(100) = (SELECT MAX(InstanceID) FROM dt.NewEvents WHERE TaskHub = @hub);
    DECLARE @after varchar(100), @owner varchar(100), @i int = 0;
    DECLARE @samples TABLE (pickup int, logical_reads bigint, cpu_us bigint);
    EXEC sys.sp_recompile N'dt._LockNextOrchestration';
    IF @compileWithHintFirst = 1
    BEGIN
        IF @supportsSweep = 0 THROW 50002, 'This procedure does not support a fixed-end pickup hint.', 1;
        SAVE TRANSACTION Warmup;
        EXEC dt._LockNextOrchestration 1, 'pickup-warmup', @lease, @AfterInstanceID = '104900', @SweepEndInstanceID = @end;
        ROLLBACK TRANSACTION Warmup; -- Keep its cached plan, not its lease.
    END;

    WHILE @i < 100
    BEGIN
        SET @owner = CONCAT('pickup-benchmark-', @i);
        IF @supportsSweep = 1 AND @after IS NOT NULL
            EXEC dt._LockNextOrchestration 1, @owner, @lease, @AfterInstanceID = @after, @SweepEndInstanceID = @end;
        ELSE
            EXEC dt._LockNextOrchestration 1, @owner, @lease;

        INSERT @samples
        SELECT TOP (1) @i, last_logical_reads, last_worker_time FROM sys.dm_exec_procedure_stats
        WHERE database_id = DB_ID() AND object_id = @proc ORDER BY last_execution_time DESC;

        SELECT @after = InstanceID FROM dt.Instances WHERE TaskHub = @hub AND LockedBy = @owner;
        IF @@ROWCOUNT <> 1 THROW 50001, 'Expected one newly leased instance per call.', 1;
        SET @i += 1;
    END;

    SELECT COUNT(*) AS pickups, AVG(logical_reads * 1.0) AS reads_per_pickup,
        AVG(cpu_us * 0.001) AS cpu_ms_per_pickup,
        MAX(CASE WHEN pickup = 0 THEN logical_reads END) AS first_pickup_reads,
        AVG(CASE WHEN pickup > 0 THEN logical_reads * 1.0 END) AS subsequent_pickup_reads FROM @samples;
    ROLLBACK;
END TRY
BEGIN CATCH
    IF XACT_STATE() <> 0 ROLLBACK;
    THROW;
END CATCH;
