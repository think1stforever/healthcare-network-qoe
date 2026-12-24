resource "observe_datastream" "snowflake_publish" {
  name        = "Snowflake_QoE_Publish"
  description = "Nonproduction outbound Snowflake -> Observe publisher stream (NETOPS_DB)"
}
