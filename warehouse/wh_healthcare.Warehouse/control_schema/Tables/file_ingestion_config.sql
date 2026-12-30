CREATE TABLE [control_schema].[file_ingestion_config] (
    [config_id]           INT           NOT NULL,
    [source_system]       VARCHAR (100) NOT NULL,
    [dataset_name]        VARCHAR (100) NOT NULL,
    [source_container]    VARCHAR (100) NOT NULL,
    [source_folder]       VARCHAR (400) NOT NULL,
    [file_prefix]         VARCHAR (100) NOT NULL,
    [file_extension]      VARCHAR (20)  NOT NULL,
    [file_format]         VARCHAR (20)  NOT NULL,
    [min_file_size_bytes] BIGINT        NOT NULL,
    [target_folder]       VARCHAR (500) NOT NULL,
    [is_active]           BIT           NOT NULL
);


GO