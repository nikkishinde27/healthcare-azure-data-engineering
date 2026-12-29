CREATE OR ALTER PROCEDURE control_schema.record_extract
    @batch_id varchar(80),
    @table_name varchar(30),
    @copied_rows bigint,
    @read_rows bigint,
    @load_mode varchar(15)
AS
BEGIN
    SET NOCOUNT ON;

    IF @read_rows IS NULL
       OR @copied_rows IS NULL
       OR @read_rows < 0
       OR @read_rows <> @copied_rows
        THROW 51000, 'Copy counts do not match.', 1;

    IF @load_mode IS NULL
       OR @load_mode NOT IN ('FULL', 'INCREMENTAL')
        THROW 51002, 'Actual extraction mode is required.', 1;

    UPDATE control_schema.extract_runs
    SET read_rows = @read_rows,
        copied_rows = @copied_rows,
        load_mode = @load_mode
    WHERE batch_id = @batch_id
      AND table_name = @table_name;

    IF @@ROWCOUNT = 0
        INSERT INTO control_schema.extract_runs
            (batch_id, table_name, read_rows, copied_rows, load_mode)
        VALUES
            (@batch_id, @table_name, @read_rows, @copied_rows, @load_mode);
END;
GO

CREATE OR ALTER PROCEDURE control_schema.commit_batch
    @batch_id varchar(80),
    @high_watermark datetime2(3),
    @expected_tables int
AS
BEGIN
    SET NOCOUNT ON;

    -- Do not move the watermark unless every table was recorded
    IF (SELECT COUNT(DISTINCT table_name)
        FROM control_schema.extract_runs
        WHERE batch_id = @batch_id) <> @expected_tables
        THROW 51001, 'Not all tables were extracted.', 1;

    UPDATE source_config
    SET last_success=@high_watermark
    FROM control_schema.source_config c
    JOIN control_schema.extract_runs r 
    ON r.table_name=c.table_name
    WHERE r.batch_id=@batch_id
        AND (c.last_success IS NULL OR c.last_success<=@high_watermark);
END;
GO
