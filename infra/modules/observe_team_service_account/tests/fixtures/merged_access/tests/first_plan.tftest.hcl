mock_provider "observe" {
  mock_resource "observe_resource_grants" {
    defaults = {
      id = "o:::dataset:41000030"
    }
  }
}

variables {
  everyone_group_oid = "o:::rbacgroup:1"
  writer_group_oid   = "o:::rbacgroup:8000000001"
}

run "plans_a_new_team_group_whose_oid_is_unknown" {
  command = plan

  assert {
    condition = (
      length(module.svc_clinical_iot.dataset_viewer_grants) == 1 &&
      module.svc_clinical_iot.dataset_viewer_grants[0].dataset_key == "clinical_iot_policy_drops"
    )
    error_message = "The first plan of a new team group must merge its entry although the group OID is not known yet."
  }
}
