mock_provider "observe" {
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
}

variables {
  team = "ms_teams"
  accounts = {
    call-quality = { daily_query_credit_limit = 5 }
  }
  dataset_keys = ["ms_teams_call_records", "clinical_iot_policy_drops"]
}

run "names_the_team_group_svc_team" {
  command = apply

  assert {
    condition     = observe_rbac_group.this.name == "svc-ms-teams" && output.group_name == "svc-ms-teams"
    error_message = "The team group must be named svc-<team>, with _ in the team written as -."
  }

  assert {
    condition     = output.group_oid == "o:::rbacgroup:8000000074"
    error_message = "The module must expose the group OID."
  }
}

run "names_each_account_svc_team_purpose_and_puts_it_in_the_team_group" {
  command = apply

  assert {
    condition     = observe_service_account.this["call-quality"].label == "svc-ms-teams-call-quality"
    error_message = "The account label must be svc-<team>-<purpose>, with _ in the team written as -."
  }

  assert {
    condition = (
      observe_rbac_group_member.this["call-quality"].group == "o:::rbacgroup:8000000074" &&
      observe_rbac_group_member.this["call-quality"].member[0].user == "o:::user:74001"
    )
    error_message = "Each team service account must be a member of the team group."
  }

  assert {
    condition = output.accounts == {
      call-quality = { id = "74001", oid = "o:::user:74001", label = "svc-ms-teams-call-quality" }
    }
    error_message = "The module must expose the ID, OID and label of each account (the ID is the token API path)."
  }
}

run "sets_the_daily_query_credit_limit_on_each_account" {
  command = apply

  assert {
    condition = (
      observe_layered_setting_record.daily_query_credits["call-quality"].setting == "QueryGovernor.userCreditsPerDay" &&
      observe_layered_setting_record.daily_query_credits["call-quality"].value_float64 == 5 &&
      observe_layered_setting_record.daily_query_credits["call-quality"].target == "o:::user:74001"
    )
    error_message = "The daily query credit limit must target the service account, not the group."
  }
}

run "contributes_one_viewer_grant_per_approved_dataset_for_the_group" {
  command = apply

  assert {
    condition = output.dataset_viewer_grants == [
      { dataset_key = "clinical_iot_policy_drops", subject = "o:::rbacgroup:8000000074", group_name = "svc-ms-teams" },
      { dataset_key = "ms_teams_call_records", subject = "o:::rbacgroup:8000000074", group_name = "svc-ms-teams" },
    ]
    error_message = "Each approved dataset key must give one viewer grant entry for the team group, sorted by key."
  }
}

run "puts_two_purposes_of_one_team_in_the_same_group" {
  command = apply

  variables {
    accounts = {
      call-quality = { daily_query_credit_limit = 5 }
      export       = { daily_query_credit_limit = 2 }
    }
  }

  override_resource {
    target = observe_service_account.this["export"]
    values = {
      id  = "74002"
      oid = "o:::user:74002"
    }
  }

  assert {
    condition = (
      keys(observe_service_account.this) == ["call-quality", "export"] &&
      { for purpose, member in observe_rbac_group_member.this : purpose => [member.group, member.member[0].user] } == {
        call-quality = ["o:::rbacgroup:8000000074", "o:::user:74001"]
        export       = ["o:::rbacgroup:8000000074", "o:::user:74002"]
      } &&
      length(output.dataset_viewer_grants) == 2
    )
    error_message = "Each account of a team joins the one team group with its own membership; the grants name the group once per dataset."
  }

  assert {
    condition = (
      observe_layered_setting_record.daily_query_credits["export"].value_float64 == 2 &&
      observe_layered_setting_record.daily_query_credits["export"].target == "o:::user:74002"
    )
    error_message = "Each account keeps its own daily credit limit."
  }
}

run "rejects_a_team_that_is_not_a_team_module_id" {
  command = plan

  variables {
    team = "MS-Teams"
  }

  expect_failures = [var.team]
}

run "rejects_a_purpose_that_is_not_lower_case_hyphen" {
  command = plan

  variables {
    accounts = {
      call_quality = { daily_query_credit_limit = 5 }
    }
  }

  expect_failures = [var.accounts]
}

run "rejects_a_credit_limit_that_is_not_positive" {
  command = plan

  variables {
    accounts = {
      call-quality = { daily_query_credit_limit = 0 }
    }
  }

  expect_failures = [var.accounts]
}

run "requires_at_least_one_account" {
  command = plan

  variables {
    accounts = {}
  }

  expect_failures = [var.accounts]
}

run "requires_at_least_one_approved_dataset" {
  command = plan

  variables {
    dataset_keys = []
  }

  expect_failures = [var.dataset_keys]
}
