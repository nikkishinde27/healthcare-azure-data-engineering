CREATE SCHEMA control_schema AUTHORIZATION dbo;
GO

CREATE TABLE control_schema.source_config (
    table_name   varchar(30)  PRIMARY KEY,
    load_mode    varchar(15)  NOT NULL,
    last_success datetime2(3) NULL
);

INSERT INTO control_schema.source_config(table_name,load_mode)
VALUES
('hospitals','FULL'),
('departments','FULL'),
('providers','FULL'),
('patients','INCREMENTAL'),
('insurance_plans','FULL'),
('appointments','INCREMENTAL'),
('encounters','INCREMENTAL'),
('claims','INCREMENTAL'),
('prescriptions','INCREMENTAL'),
('lab_results','INCREMENTAL');

CREATE TABLE control_schema.extract_runs (
    batch_id    varchar(80) NOT NULL,
    table_name  varchar(30) NOT NULL,
    read_rows   bigint      NOT NULL,
    copied_rows bigint      NOT NULL,
    load_mode   varchar(15) NOT NULL
);
