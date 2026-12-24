mock_provider "observe" {
  override_during = plan

  mock_resource "observe_rbac_group" {
    defaults = {
      oid = "o:::rbacgroup:8000000074"
    }
  }

  mock_resource "observe_service_account" {
    defaults = {
      id  = "74001"
      oid = "o:::user:74001"
    }
  }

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

run "accepts_the_account_entries_as_acl_input" {
  command = plan

  assert {
    condition = module.svc_clinical_iot.dataset_viewer_grants == [
      { dataset_key = "clinical_iot_policy_drops", subject = "o:::rbacgroup:8000000074", group_name = "svc-clinical-iot" },
    ]
    error_message = "The team group must contribute a viewer entry only for its approved dataset."
  }

  assert {
    condition     = keys(module.access.target_oids) == ["clinical_iot_iomt_internet_traffic", "clinical_iot_policy_drops"]
    error_message = "The account entries must not add or remove a dataset ACL."
  }
}
