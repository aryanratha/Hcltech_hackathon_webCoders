-- =============================================================================
-- ABC Motors | Cloud Data Engineering Platform
-- Script 03: File Formats & External Stage
-- =============================================================================

USE ROLE ACCOUNTADMIN;
USE WAREHOUSE ABC_MOTORS_WH;
USE DATABASE ABC_MOTORS_DB;
USE SCHEMA RAW;

-- CSV format matching Day 1 / Day 2 / Day 3 extracts
CREATE OR REPLACE FILE FORMAT CSV_STD_FORMAT
    TYPE = 'CSV'
    FIELD_DELIMITER = ','
    SKIP_HEADER = 1
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    EMPTY_FIELD_AS_NULL = TRUE
    NULL_IF = ('', 'NULL', 'null', 'NA')
    TRIM_SPACE = TRUE
    ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE
    COMMENT = 'Standard CSV format for ABC Motors batch and CDC files';

-- JSON format for Quality Inspection events
CREATE OR REPLACE FILE FORMAT JSON_STD_FORMAT
    TYPE = 'JSON'
    STRIP_OUTER_ARRAY = TRUE
    IGNORE_UTF8_ERRORS = TRUE
    COMMENT = 'Standard JSON format for ABC Motors quality inspection events';

-- External Stage pointing to AWS S3 raw/ prefix
CREATE OR REPLACE STAGE ABC_MOTORS_S3_STAGE
    STORAGE_INTEGRATION = ABC_MOTORS_S3_INT
    URL = 's3://car-manufacturing-pipeline-webcoders/raw/'
    FILE_FORMAT = CSV_STD_FORMAT
    COMMENT = 'External S3 stage for ABC Motors raw manufacturing & sales files';

-- Verify connectivity once IAM trust policy is attached
LIST @ABC_MOTORS_S3_STAGE;
