CREATE TABLE [audit_schema].[sql_ingestion_audit] (
    [audit_id]        VARCHAR (100)  NOT NULL,
    [batch_id]        VARCHAR (100)  NOT NULL,
    [pipeline_run_id] VARCHAR (100)  NOT NULL,
    [pipeline_name]   VARCHAR (100)  NOT NULL,
    [business_date]   DATE           NOT NULL,
    [config_id]       INT            NOT NULL,
    [source_schema]   VARCHAR (100)  NOT NULL,
    [source_table]    VARCHAR (100)  NOT NULL,
    [load_mode]       VARCHAR (20)   NOT NULL,
    [low_watermark]   DATETIME2 (3)  NULL,
    [high_watermark]  DATETIME2 (3)  NULL,
    [target_path]     VARCHAR (1000) NULL,
    [rows_read]       BIGINT         NULL,
    [rows_copied]     BIGINT         NULL,
    [start_time]      DATETIME2 (3)  NOT NULL,
    [end_time]        DATETIME2 (3)  NULL,
    [status]          VARCHAR (30)   NOT NULL,
    [error_message]   VARCHAR (4000) NULL
);


GO