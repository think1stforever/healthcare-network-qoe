mock_provider "observe" {
  override_during = plan
  mock_resource "observe_resource_grants" {
    defaults = {
      id = "o:::dataset:41000060"
    }
  }
}

variables {
  everyone_group_oid = "o:::rbacgroup:1"
  writer_group_oid   = "o:::rbacgroup:8000000001"
  managed_datasets = {
    sdwan_sites = {
      oid         = "o:::dataset:41000061"
      object_tags = { environment = "prod" }
    }
    sdwan_qoe_link = {
      oid         = "o:::dataset:41000062"
      object_tags = { environment = "dev" }
    }
    unclassified = {
      oid         = "o:::dataset:41000063"
      object_tags = { team = "platform" }
    }
  }
}

run "grants_only_environment_prod_datasets" {
  command = plan

  assert {
    condition     = keys(observe_resource_grants.qoe) == ["sdwan_sites"]
    error_message = "Only managed datasets tagged environment=prod may receive an ACL."
  }

  assert {
    condition = alltrue([
      for resource in values(observe_resource_grants.qoe) : (
        length(resource.grant) == 2 &&
        anytrue([
          for grant in resource.grant : (
            grant.subject == var.everyone_group_oid && grant.role == "dataset_viewer"
          )
        ]) &&
        anytrue([
          for grant in resource.grant : (
            grant.subject == var.writer_group_oid && grant.role == "dataset_editor"
          )
        ])
      )
    ])
    error_message = "Everyone must have Viewer and the Terraform service-account group must have Editor."
  }

  assert {
    condition = alltrue(flatten([
      for resource in values(observe_resource_grants.qoe) : [
        for grant in resource.grant : (
          contains(local.allowed_object_roles, grant.role) &&
          !contains(local.forbidden_writer_roles, grant.role)
        )
      ]
    ]))
    error_message = "The writer may not receive token, service-account, or RBAC-admin permissions."
  }

  assert {
    condition = output.target_oids == {
      sdwan_sites = "o:::dataset:41000061"
    }
    error_message = "The target OID output must include only prod-tagged datasets."
  }
}

run "adds_service_account_viewers_and_keeps_existing_grants" {
  command = plan

  variables {
    managed_datasets = {
      sdwan_sites = {
        oid         = "o:::dataset:41000061"
        object_tags = { environment = "prod" }
      }
      elisity_policy_drops = {
        oid         = "o:::dataset:41000064"
        object_tags = { environment = "prod" }
      }
    }
    service_account_viewer_grants = [
      { dataset_key = "elisity_policy_drops", subject = "o:::rbacgroup:8000000074", group_name = "svc-elisity" },
      { dataset_key = "elisity_policy_drops", subject = "o:::rbacgroup:8000000075", group_name = "svc-ms-teams" },
    ]
  }

  assert {
    condition = toset([
      for grant in observe_resource_grants.qoe["elisity_policy_drops"].grant : [grant.subject, grant.role]
      ]) == toset([
      [var.everyone_group_oid, "dataset_viewer"],
      [var.writer_group_oid, "dataset_editor"],
      ["o:::rbacgroup:8000000074", "dataset_viewer"],
      ["o:::rbacgroup:8000000075", "dataset_viewer"],
    ])
    error_message = "Approved team service account groups must be added as Viewer next to the existing Everyone and writer grants."
  }

  assert {
    condition = toset([
      for grant in observe_resource_grants.qoe["sdwan_sites"].grant : [grant.subject, grant.role]
      ]) == toset([
      [var.everyone_group_oid, "dataset_viewer"],
      [var.writer_group_oid, "dataset_editor"],
    ])
    error_message = "A dataset without approved service accounts must keep exactly its existing grants."
  }
}

run "rejects_a_service_account_grant_for_a_dataset_without_a_prod_acl" {
  command = plan

  variables {
    service_account_viewer_grants = [
      { dataset_key = "sdwan_qoe_link", subject = "o:::rbacgroup:8000000074", group_name = "svc-elisity" },
    ]
  }

  expect_failures = [var.service_account_viewer_grants]
}

run "adds_a_service_account_viewer_to_a_dev_tagged_dataset_when_dev_is_listed" {
  command = plan

  variables {
    acl_environments  = ["prod", "dev"]
    viewer_group_oids = ["o:::rbacgroup:8000000010"]
    service_account_viewer_grants = [
      { dataset_key = "sdwan_qoe_link", subject = "o:::rbacgroup:8000000076", group_name = "svc-portal" },
    ]
  }

  assert {
    condition = toset([
      for grant in observe_resource_grants.qoe["sdwan_qoe_link"].grant : [grant.subject, grant.role]
      ]) == toset([
      ["o:::rbacgroup:8000000010", "dataset_viewer"],
      ["o:::rbacgroup:8000000076", "dataset_viewer"],
      [var.writer_group_oid, "dataset_editor"],
    ])
    error_message = "A team group may read a dev-tagged dataset in the Prod tenant when its ACL environment is listed."
  }
}

run "rejects_a_service_account_grant_for_an_untagged_dataset" {
  command = plan

  variables {
    acl_environments = ["prod", "dev"]
    service_account_viewer_grants = [
      { dataset_key = "unclassified", subject = "o:::rbacgroup:8000000076", group_name = "svc-portal" },
    ]
  }

  expect_failures = [var.service_account_viewer_grants]
}

run "rejects_a_user_as_a_viewer_because_grants_name_the_team_group" {
  command = plan

  variables {
    service_account_viewer_grants = [
      { dataset_key = "sdwan_sites", subject = "o:::user:74001", group_name = "svc-elisity" },
    ]
  }

  expect_failures = [var.service_account_viewer_grants]
}

run "rejects_a_human_role_group_as_a_service_account_viewer" {
  command = plan

  variables {
    service_account_viewer_grants = [
      { dataset_key = "sdwan_sites", subject = "o:::rbacgroup:8000000098", group_name = "sso-observe-readonly" },
    ]
  }

  expect_failures = [var.service_account_viewer_grants]
}

run "rejects_the_everyone_or_writer_group_under_a_team_group_name" {
  command = plan

  variables {
    service_account_viewer_grants = [
      { dataset_key = "sdwan_sites", subject = "o:::rbacgroup:1", group_name = "svc-elisity" },
    ]
  }

  expect_failures = [var.service_account_viewer_grants]
}

run "rejects_the_writer_group_under_a_team_group_name" {
  command = plan

  variables {
    service_account_viewer_grants = [
      { dataset_key = "sdwan_sites", subject = "o:::rbacgroup:8000000001", group_name = "svc-elisity" },
    ]
  }

  expect_failures = [var.service_account_viewer_grants]
}

run "adds_no_power_user_grant_by_default" {
  command = plan

  assert {
    condition     = alltrue([for resource in values(observe_resource_grants.qoe) : length(resource.grant) == 2])
    error_message = "Without a power-user group, each ACL keeps exactly Everyone Viewer and the writer Editor, so the Prod plan shows no change."
  }
}

run "gives_the_power_user_group_editor_on_each_prod_dataset" {
  command = plan

  variables {
    poweruser_group_oid = "o:::rbacgroup:8000000099"
  }

  assert {
    condition = toset([
      for grant in observe_resource_grants.qoe["sdwan_sites"].grant : [grant.subject, grant.role]
      ]) == toset([
      [var.everyone_group_oid, "dataset_viewer"],
      [var.writer_group_oid, "dataset_editor"],
      ["o:::rbacgroup:8000000099", "dataset_editor"],
    ])
    error_message = "The power-user group must get Editor next to the existing grants, and nothing else."
  }
}

run "rejects_a_power_user_that_is_not_a_group" {
  command = plan

  variables {
    poweruser_group_oid = "o:::user:74001"
  }

  expect_failures = [var.poweruser_group_oid]
}

run "rejects_the_everyone_or_writer_group_as_the_power_user_group" {
  command = plan

  variables {
    poweruser_group_oid = "o:::rbacgroup:1"
  }

  expect_failures = [var.poweruser_group_oid]
}

run "rejects_the_writer_group_as_the_power_user_group" {
  command = plan

  variables {
    poweruser_group_oid = "o:::rbacgroup:8000000001"
  }

  expect_failures = [var.poweruser_group_oid]
}
run "replaces_everyone_with_the_human_viewer_set" {
  command = plan

  variables {
    viewer_group_oids = ["o:::rbacgroup:8000000010", "o:::rbacgroup:8000000011"]
    viewer_user_oids  = ["o:::user:74001"]
  }

  assert {
    condition = toset([
      for grant in observe_resource_grants.qoe["sdwan_sites"].grant : [grant.subject, grant.role]
      ]) == toset([
      ["o:::rbacgroup:8000000010", "dataset_viewer"],
      ["o:::rbacgroup:8000000011", "dataset_viewer"],
      ["o:::user:74001", "dataset_viewer"],
      [var.writer_group_oid, "dataset_editor"],
    ])
    error_message = "With a human viewer set, Everyone has no grant; each viewer group and each listed user gets Viewer; the writer keeps Editor."
  }

  assert {
    condition     = keys(observe_resource_grants.qoe) == ["sdwan_sites"]
    error_message = "Without dev in acl_environments, only prod-tagged datasets get an ACL."
  }
}

run "keeps_service_account_viewers_with_the_human_viewer_set" {
  command = plan

  variables {
    viewer_group_oids = ["o:::rbacgroup:8000000010"]
    service_account_viewer_grants = [
      { dataset_key = "sdwan_sites", subject = "o:::rbacgroup:8000000074", group_name = "svc-platform" },
    ]
  }

  assert {
    condition = toset([
      for grant in observe_resource_grants.qoe["sdwan_sites"].grant : [grant.subject, grant.role]
      ]) == toset([
      ["o:::rbacgroup:8000000010", "dataset_viewer"],
      ["o:::rbacgroup:8000000074", "dataset_viewer"],
      [var.writer_group_oid, "dataset_editor"],
    ])
    error_message = "The merged service account Viewer grants must stay when Everyone is replaced."
  }
}

run "gives_dev_tagged_datasets_an_acl_when_dev_is_listed" {
  command = plan

  variables {
    acl_environments  = ["prod", "dev"]
    viewer_group_oids = ["o:::rbacgroup:8000000010"]
  }

  assert {
    condition     = keys(observe_resource_grants.qoe) == ["sdwan_qoe_link", "sdwan_sites"]
    error_message = "With dev listed, dev-tagged datasets get an ACL; untagged datasets still get none."
  }

  assert {
    condition = toset([
      for grant in observe_resource_grants.qoe["sdwan_qoe_link"].grant : [grant.subject, grant.role]
      ]) == toset([
      ["o:::rbacgroup:8000000010", "dataset_viewer"],
      [var.writer_group_oid, "dataset_editor"],
    ])
    error_message = "A dev-tagged dataset gets the same ACL as a prod dataset: the viewer set as Viewer, the writer as Editor, no Everyone."
  }

  assert {
    condition     = keys(output.target_oids) == ["sdwan_qoe_link", "sdwan_sites"]
    error_message = "The target OID output must list every dataset that gets an ACL."
  }
}

run "rejects_everyone_as_a_viewer_group" {
  command = plan

  variables {
    viewer_group_oids = ["o:::rbacgroup:1"]
  }

  expect_failures = [var.viewer_group_oids]
}

run "rejects_the_writer_as_a_viewer_group" {
  command = plan

  variables {
    viewer_group_oids = ["o:::rbacgroup:8000000001"]
  }

  expect_failures = [var.viewer_group_oids]
}

run "rejects_a_user_in_the_viewer_groups" {
  command = plan

  variables {
    viewer_group_oids = ["o:::user:74001"]
  }

  expect_failures = [var.viewer_group_oids]
}

run "rejects_a_group_in_the_viewer_users" {
  command = plan

  variables {
    viewer_group_oids = ["o:::rbacgroup:8000000010"]
    viewer_user_oids  = ["o:::rbacgroup:8000000011"]
  }

  expect_failures = [var.viewer_user_oids]
}

run "rejects_viewer_users_while_everyone_still_views" {
  command = plan

  variables {
    viewer_user_oids = ["o:::user:74001"]
  }

  expect_failures = [var.viewer_user_oids]
}

run "rejects_an_environment_other_than_prod_or_dev" {
  command = plan

  variables {
    acl_environments = ["prod", "stage"]
  }

  expect_failures = [var.acl_environments]
}

run "rejects_environments_without_prod" {
  command = plan

  variables {
    acl_environments = ["dev"]
  }

  expect_failures = [var.acl_environments]
}

run "rejects_the_same_viewer_group_twice" {
  command = plan

  variables {
    viewer_group_oids = ["o:::rbacgroup:8000000010", "o:::rbacgroup:8000000010"]
  }

  expect_failures = [var.viewer_group_oids]
}

run "gives_a_named_owner_editor_next_to_the_viewer_set" {
  command = plan

  variables {
    viewer_group_oids = ["o:::rbacgroup:8000000010", "o:::rbacgroup:8000000011"]
    named_editor_grants = [
      { dataset_key = "sdwan_sites", subject = "o:::user:74002" },
    ]
  }

  assert {
    condition = toset([
      for grant in observe_resource_grants.qoe["sdwan_sites"].grant : [grant.subject, grant.role]
      ]) == toset([
      ["o:::rbacgroup:8000000010", "dataset_viewer"],
      ["o:::rbacgroup:8000000011", "dataset_viewer"],
      [var.writer_group_oid, "dataset_editor"],
      ["o:::user:74002", "dataset_editor"],
    ])
    error_message = "A named owner must get Editor on its dataset next to the viewer set and the writer."
  }
}

run "adds_no_named_editor_by_default" {
  command = plan

  assert {
    condition = alltrue([
      for grant in observe_resource_grants.qoe["sdwan_sites"].grant : !startswith(grant.subject, "o:::user:")
    ])
    error_message = "Without named_editor_grants no user gets a grant."
  }
}

run "rejects_a_group_as_a_named_editor" {
  command = plan

  variables {
    named_editor_grants = [
      { dataset_key = "sdwan_sites", subject = "o:::rbacgroup:8000000010" },
    ]
  }

  expect_failures = [var.named_editor_grants]
}

run "rejects_a_named_editor_for_a_dataset_without_an_acl" {
  command = plan

  variables {
    named_editor_grants = [
      { dataset_key = "unclassified", subject = "o:::user:74002" },
    ]
  }

  expect_failures = [var.named_editor_grants]
}

run "rejects_the_same_named_editor_twice_on_one_dataset" {
  command = plan

  variables {
    named_editor_grants = [
      { dataset_key = "sdwan_sites", subject = "o:::user:74002" },
      { dataset_key = "sdwan_sites", subject = "o:::user:74002" },
    ]
  }

  expect_failures = [var.named_editor_grants]
}

run "adds_no_object_acl_by_default" {
  command = plan

  assert {
    condition     = length(observe_resource_grants.objects) == 0
    error_message = "Without managed_objects no dashboard, worksheet or monitor gets an ACL."
  }
}

run "gives_dashboards_worksheets_and_monitors_the_object_acl" {
  command = plan

  variables {
    viewer_group_oids = ["o:::rbacgroup:8000000010", "o:::rbacgroup:8000000011"]
    viewer_user_oids  = ["o:::user:74001"]
    managed_objects = {
      dashboard_41000065 = {
        oid         = "o:::dashboard:41000065"
        editor_oids = ["o:::user:74003"]
        viewer_oids = ["o:::rbacgroup:8000000020"]
      }
      worksheet_41000066 = {
        oid         = "o:::worksheet:41000066"
        editor_oids = ["o:::user:74004"]
      }
      monitor_41000067 = {
        oid = "o:::monitor:41000067"
      }
    }
  }

  assert {
    condition = toset([
      for grant in observe_resource_grants.objects["dashboard_41000065"].grant : [grant.subject, grant.role]
      ]) == toset([
      ["o:::rbacgroup:8000000010", "dashboard_viewer"],
      ["o:::rbacgroup:8000000011", "dashboard_viewer"],
      ["o:::user:74001", "dashboard_viewer"],
      ["o:::rbacgroup:8000000020", "dashboard_viewer"],
      [var.writer_group_oid, "dashboard_editor"],
      ["o:::user:74003", "dashboard_editor"],
    ])
    error_message = "A dashboard gets dashboard roles: the viewer set and the extra viewers get Viewer; the writer and the named editors get Editor; Everyone gets nothing."
  }

  assert {
    condition = toset([
      for grant in observe_resource_grants.objects["worksheet_41000066"].grant : [grant.subject, grant.role]
      ]) == toset([
      ["o:::rbacgroup:8000000010", "worksheet_viewer"],
      ["o:::rbacgroup:8000000011", "worksheet_viewer"],
      ["o:::user:74001", "worksheet_viewer"],
      [var.writer_group_oid, "worksheet_editor"],
      ["o:::user:74004", "worksheet_editor"],
    ])
    error_message = "A worksheet gets worksheet roles and its owner keeps Editor."
  }

  assert {
    condition = toset([
      for grant in observe_resource_grants.objects["monitor_41000067"].grant : [grant.subject, grant.role]
      ]) == toset([
      ["o:::rbacgroup:8000000010", "monitor_viewer"],
      ["o:::rbacgroup:8000000011", "monitor_viewer"],
      ["o:::user:74001", "monitor_viewer"],
      [var.writer_group_oid, "monitor_editor"],
    ])
    error_message = "A monitor gets monitor roles."
  }

  assert {
    condition     = observe_resource_grants.objects["monitor_41000067"].oid == "o:::monitor:41000067"
    error_message = "Each object ACL targets its own object OID."
  }

  assert {
    condition     = keys(observe_resource_grants.qoe) == ["sdwan_sites"]
    error_message = "The object ACLs do not change the dataset ACLs."
  }
}

run "rejects_an_object_acl_while_everyone_still_views" {
  command = plan

  variables {
    managed_objects = {
      dashboard_41000065 = { oid = "o:::dashboard:41000065" }
    }
  }

  expect_failures = [var.managed_objects]
}

run "rejects_a_dataset_or_monitorv2_oid_as_an_object" {
  command = plan

  variables {
    viewer_group_oids = ["o:::rbacgroup:8000000010"]
    managed_objects = {
      dataset_41000061 = { oid = "o:::dataset:41000061" }
      monitor_41000067 = { oid = "o:::monitorv2:41000067" }
    }
  }

  expect_failures = [var.managed_objects]
}

run "rejects_a_group_as_a_named_object_editor" {
  command = plan

  variables {
    viewer_group_oids = ["o:::rbacgroup:8000000010"]
    managed_objects = {
      dashboard_41000065 = { oid = "o:::dashboard:41000065", editor_oids = ["o:::rbacgroup:8000000010"] }
    }
  }

  expect_failures = [var.managed_objects]
}

run "rejects_the_same_named_object_editor_twice" {
  command = plan

  variables {
    viewer_group_oids = ["o:::rbacgroup:8000000010"]
    managed_objects = {
      dashboard_41000065 = { oid = "o:::dashboard:41000065", editor_oids = ["o:::user:74003", "o:::user:74003"] }
    }
  }

  expect_failures = [var.managed_objects]
}

run "rejects_everyone_the_writer_a_viewer_group_or_a_user_as_an_extra_object_viewer" {
  command = plan

  variables {
    viewer_group_oids = ["o:::rbacgroup:8000000010"]
    managed_objects = {
      dashboard_1 = { oid = "o:::dashboard:1", viewer_oids = ["o:::rbacgroup:1"] }
      dashboard_2 = { oid = "o:::dashboard:2", viewer_oids = ["o:::rbacgroup:8000000001"] }
      dashboard_3 = { oid = "o:::dashboard:3", viewer_oids = ["o:::rbacgroup:8000000010"] }
      dashboard_4 = { oid = "o:::dashboard:4", viewer_oids = ["o:::user:74001"] }
    }
  }

  expect_failures = [var.managed_objects]
}

run "gives_datastreams_the_object_acl_with_datastream_roles" {
  command = plan

  variables {
    viewer_group_oids = ["o:::rbacgroup:8000000010"]
    viewer_user_oids  = ["o:::user:74001"]
    managed_objects = {
      datastream_41000068 = {
        oid         = "o:::datastream:41000068"
        editor_oids = ["o:::user:74005"]
      }
    }
  }

  assert {
    condition = toset([
      for grant in observe_resource_grants.objects["datastream_41000068"].grant : [grant.subject, grant.role]
      ]) == toset([
      ["o:::rbacgroup:8000000010", "datastream_viewer"],
      ["o:::user:74001", "datastream_viewer"],
      [var.writer_group_oid, "datastream_editor"],
      ["o:::user:74005", "datastream_editor"],
    ])
    error_message = "A datastream gets datastream roles: the viewer set gets Viewer; the writer and its owner get Editor; Everyone gets nothing."
  }
}

run "gives_an_owner_group_editor_and_no_viewer_grant_on_the_same_object" {
  command = plan

  variables {
    viewer_group_oids = ["o:::rbacgroup:8000000010", "o:::rbacgroup:8000000020"]
    owner_group_oids  = ["o:::rbacgroup:8000000020"]
    managed_objects = {
      datastream_41000069 = {
        oid         = "o:::datastream:41000069"
        editor_oids = ["o:::rbacgroup:8000000020"]
      }
    }
  }

  assert {
    condition = toset([
      for grant in observe_resource_grants.objects["datastream_41000069"].grant : [grant.subject, grant.role]
      ]) == toset([
      ["o:::rbacgroup:8000000010", "datastream_viewer"],
      [var.writer_group_oid, "datastream_editor"],
      ["o:::rbacgroup:8000000020", "datastream_editor"],
    ])
    error_message = "An owner group gets Editor and not also Viewer; the other viewer groups keep Viewer."
  }
}

run "rejects_everyone_or_the_writer_as_an_owner_group" {
  command = plan

  variables {
    viewer_group_oids = ["o:::rbacgroup:8000000010"]
    owner_group_oids  = ["o:::rbacgroup:1", "o:::rbacgroup:8000000001"]
  }

  expect_failures = [var.owner_group_oids]
}
