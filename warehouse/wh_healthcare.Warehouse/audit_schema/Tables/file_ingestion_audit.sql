CREATE TABLE [audit_schema].[file_ingestion_audit] (
    [audit_id]             VARCHAR (100)  NOT NULL,
    [batch_id]             VARCHAR (100)  NOT NULL,
    [pipeline_run_id]      VARCHAR (100)  NOT NULL,
    [pipeline_name]        VARCHAR (100)  NOT NULL,
    [business_date]        DATE           NOT NULL,
    [config_id]            INT            NOT NULL,
    [source_system]        VARCHAR (100)  NOT NULL,
    [dataset_name]         VARCHAR (100)  NOT NULL,
    [file_name]            VARCHAR (255)  NOT NULL,
    [source_path]          VARCHAR (1000) NOT NULL,
    [target_path]          VARCHAR (1000) NULL,
    [source_file_size]     BIGINT         NULL,
    [source_last_modified] DATETIME2 (3)  NULL,
    [target_file_size]     BIGINT         NULL,
    [start_time]           DATETIME2 (3)  NOT NULL,
    [end_time]             DATETIME2 (3)  NULL,
    [status]               VARCHAR (30)   NOT NULL,
    [error_message]        VARCHAR (4000) NULL
);


GO