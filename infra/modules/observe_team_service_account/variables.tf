variable "team" {
  description = "Team module ID from infra/prod/teams.tf, for example clinical_iot or ms_teams."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9]*(_[a-z0-9]+)*$", var.team))
    error_message = "team must be lower_snake_case, like the team module IDs in infra/prod/teams.tf."
  }
}

variable "accounts" {
  description = "Service accounts of the team by purpose (for example query or call-quality), each with the Observe query credits that it can use in one day (QueryGovernor.userCreditsPerDay)."
  type = map(object({
    daily_query_credit_limit = number
  }))

  validation {
    condition     = length(var.accounts) > 0
    error_message = "accounts must name at least one purpose."
  }

  validation {
    condition     = alltrue([for purpose in keys(var.accounts) : can(regex("^[a-z][a-z0-9]*(-[a-z0-9]+)*$", purpose))])
    error_message = "Each purpose must be lower-case-hyphen, for example query or call-quality."
  }

  validation {
    condition     = alltrue([for account in values(var.accounts) : account.daily_query_credit_limit > 0])
    error_message = "Each daily_query_credit_limit must be more than 0."
  }
}

variable "dataset_keys" {
  description = "Keys in local.managed_dataset_targets (infra/prod/rbac.tf) of the datasets that the team group may read."
  type        = set(string)

  validation {
    condition     = length(var.dataset_keys) > 0
    error_message = "dataset_keys must name at least one approved dataset."
  }
}
