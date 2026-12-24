mock_provider "observe" {
  mock_resource "observe_dataset" {
    defaults = {
      id = "41000081"
    }
  }

  mock_resource "observe_resource_grants" {
    defaults = {
      id = "o:::dataset:41000081"
    }
  }
}

variables {
  everyone_group_oid = "o:::rbacgroup:1"
  writer_group_oid   = "o:::rbacgroup:8000000001"
}

run "uses_static_key_for_new_prod_dataset_with_unknown_oid" {
  command = plan

  assert {
    condition     = keys(module.access.target_oids) == ["new_prod_dataset"]
    error_message = "The ACL for a new prod dataset must use a static key, not its unknown OID."
  }
}
