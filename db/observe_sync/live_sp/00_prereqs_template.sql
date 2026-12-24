-- Prerequisites template for the OPTIONAL native in-Snowflake OBS_SYNC live connector.
-- Note: For the zero-ACCOUNTADMIN external Python runner path, see db/observe_sync/README.md.
--
-- Before running:
--   1. Replace <YOUR_OBSERVE_CUSTOMER_ID> with your Observe tenant/customer ID
--      (repo placeholder default is 000000000000) and update ALLOWED_COLLECTOR_URL
--      in 01_create_sp_obs_sync_publish_live.sql (plus OBS_SYNC_LIVE_ROUTE_CONFIG.COLLECTOR_URL).
--   2. Replace <OBSERVE_DATASTREAM_BEARER_TOKEN> with the write-only Observe datastream
--      bearer token (<token_id>:<secret>). Never commit real tokens to Git.
--   3. Replace ops-alerts@example.org with verified Snowsight email recipient(s)
--      (User Profile -> Email -> Verify Email) and update VALID_EMAIL_RE and
--      DEFAULT_ALERT_EMAIL in 01_create_sp_obs_sync_publish_live.sql (plus ALERT_EMAIL
--      in OBS_SYNC_LIVE_ROUTE_CONFIG and 03_create_alert_obs_sync_live_failure.sql).

USE ROLE ACCOUNTADMIN;
USE DATABASE NETOPS_DB;
USE SCHEMA OBSERVE_SYNC;

CREATE OR REPLACE NETWORK RULE NETOPS_DB.OBSERVE_SYNC.OBSERVE_OBS_SYNC_COLLECTOR_RULE
    TYPE = HOST_PORT
    MODE = EGRESS
    VALUE_LIST = ('<YOUR_OBSERVE_CUSTOMER_ID>.collect.observeinc.com:443')
    COMMENT = 'Observe HTTP collector egress for native OBS_SYNC live connector';

CREATE OR REPLACE SECRET NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_OBSERVE_INGEST_TOKEN
    TYPE = GENERIC_STRING
    SECRET_STRING = '<OBSERVE_DATASTREAM_BEARER_TOKEN>'
    COMMENT = 'Write-only Observe datastream ingest token for OBSERVE_SYNC.SP_OBS_SYNC_PUBLISH_LIVE';

CREATE OR REPLACE EXTERNAL ACCESS INTEGRATION QOE_OBSERVE_OBS_SYNC_EAI
    ALLOWED_NETWORK_RULES = (NETOPS_DB.OBSERVE_SYNC.OBSERVE_OBS_SYNC_COLLECTOR_RULE)
    ALLOWED_AUTHENTICATION_SECRETS = (NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_OBSERVE_INGEST_TOKEN)
    ENABLED = TRUE
    COMMENT = 'External Access Integration for native OBS_SYNC live connector';

CREATE OR REPLACE NOTIFICATION INTEGRATION OPS_EMAIL_INT
    TYPE = EMAIL
    ENABLED = TRUE
    ALLOWED_RECIPIENTS = ('ops-alerts@example.org')
    COMMENT = 'Email alerts for OBS_SYNC live publish task and route failures';

GRANT USAGE ON INTEGRATION QOE_OBSERVE_OBS_SYNC_EAI TO ROLE NETOPS_ENG_ROLE;
GRANT READ ON SECRET NETOPS_DB.OBSERVE_SYNC.OBS_SYNC_OBSERVE_INGEST_TOKEN TO ROLE NETOPS_ENG_ROLE;
GRANT USAGE ON INTEGRATION OPS_EMAIL_INT TO ROLE NETOPS_ENG_ROLE;
-- If not already granted to NETOPS_ENG_ROLE:
-- GRANT EXECUTE TASK, EXECUTE ALERT ON ACCOUNT TO ROLE NETOPS_ENG_ROLE;
