-- =============================================================================
-- ABC Motors | Cloud Data Engineering Platform
-- Script 02: Keyless AWS S3 Storage Integration
-- =============================================================================
-- Configured for AWS account 445187562289 and S3 bucket car-manufacturing-pipeline-webcoders.
-- After executing, run DESC INTEGRATION ABC_MOTORS_S3_INT; and paste:
--   STORAGE_AWS_IAM_USER_ARN   -> aws/iam/snowflake_trust_policy.json
--   STORAGE_AWS_EXTERNAL_ID    -> aws/iam/snowflake_trust_policy.json

USE ROLE ACCOUNTADMIN;

CREATE OR REPLACE STORAGE INTEGRATION ABC_MOTORS_S3_INT
    TYPE = EXTERNAL_STAGE
    STORAGE_PROVIDER = 'S3'
    ENABLED = TRUE
    STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::445187562289:role/snowflake-car-manufacturing-pipeline-webcoders-role'
    STORAGE_ALLOWED_LOCATIONS = ('s3://car-manufacturing-pipeline-webcoders/raw/')
    COMMENT = 'Keyless IAM-based integration between Snowflake and ABC Motors S3 raw zone';

DESC INTEGRATION ABC_MOTORS_S3_INT;
