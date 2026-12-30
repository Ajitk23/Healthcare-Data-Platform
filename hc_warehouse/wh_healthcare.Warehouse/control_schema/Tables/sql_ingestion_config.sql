CREATE TABLE [control_schema].[sql_ingestion_config] (
    [config_id]        INT           NOT NULL,
    [source_schema]    VARCHAR (100) NOT NULL,
    [source_table]     VARCHAR (100) NOT NULL,
    [load_group]       VARCHAR (30)  NOT NULL,
    [load_mode]        VARCHAR (20)  NOT NULL,
    [watermark_column] VARCHAR (100) NOT NULL,
    [last_watermark]   DATETIME2 (3) NULL,
    [target_folder]    VARCHAR (500) NOT NULL,
    [is_active]        BIT           NOT NULL
);


GO