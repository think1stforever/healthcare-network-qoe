variable "everyone_group_oid" {
  type = string

  validation {
    condition     = startswith(var.everyone_group_oid, "o:::rbacgroup:")
    error_message = "everyone_group_oid must be an Observe RBAC group OID."
  }
}

variable "writer_group_oid" {
  type = string

  validation {
    condition     = startswith(var.writer_group_oid, "o:::rbacgroup:") && var.writer_group_oid != var.everyone_group_oid
    error_message = "writer_group_oid must be a distinct Observe RBAC group OID."
  }
}

variable "managed_datasets" {
  type = map(object({
    oid         = string
    object_tags = map(string)
  }))
}

variable "service_account_viewer_grants" {
  description = "Viewer grants of team service account groups (svc-<team>), from the dataset_viewer_grants output of observe_team_service_account."
  type = list(object({
    dataset_key = string
    subject     = string
    group_name  = string
  }))
  default = []

  validation {
    condition = alltrue([
      for grant in var.service_account_viewer_grants :
      startswith(grant.subject, "o:::rbacgroup:") && can(regex("^svc-[a-z][a-z0-9]*(-[a-z0-9]+)*$", grant.group_name))
    ])
    error_message = "Each service_account_viewer_grants subject must be a team service account group (svc-<team>), not a user or a human role group."
  }

  validation {
    condition = alltrue([
      for grant in var.service_account_viewer_grants :
      !contains([var.everyone_group_oid, var.writer_group_oid], grant.subject)
    ])
    error_message = "service_account_viewer_grants must not name the Everyone or the writer group."
  }

  validation {
    condition = alltrue([
      for grant in var.service_account_viewer_grants :
      contains(var.acl_environments, try(var.managed_datasets[grant.dataset_key].object_tags["environment"], ""))
    ])
    error_message = "Each service_account_viewer_grants dataset_key must be a managed_datasets key whose environment tag is in acl_environments, so that the dataset has an ACL."
  }
}

variable "poweruser_group_oid" {
  description = "Optional power-user group (sso-observe-poweruser) that gets Editor on every Terraform-managed Prod dataset. Null adds no grant."
  type        = string
  default     = null

  validation {
    condition = var.poweruser_group_oid == null ? true : (
      startswith(coalesce(var.poweruser_group_oid, "-"), "o:::rbacgroup:") &&
      !contains([var.everyone_group_oid, var.writer_group_oid], var.poweruser_group_oid)
    )
    error_message = "poweruser_group_oid must be a group OID that is not the Everyone or the writer group."
  }
}

variable "viewer_group_oids" {
  description = "Human viewer set (Stage 2): the Read-only, Creator and restricted data role groups. Each gets Viewer and replaces the Everyone Viewer grant. Empty keeps Everyone Viewer."
  type        = list(string)
  default     = []

  validation {
    condition = alltrue([
      for group in var.viewer_group_oids :
      startswith(group, "o:::rbacgroup:") && !contains([var.everyone_group_oid, var.writer_group_oid], group)
    ]) && length(distinct(var.viewer_group_oids)) == length(var.viewer_group_oids)
    error_message = "viewer_group_oids must be distinct group OIDs that are not the Everyone or the writer group."
  }
}

variable "viewer_user_oids" {
  description = "Accounts that are in no viewer group but must keep Viewer when Everyone is replaced (observe-reader). Allowed only with viewer_group_oids."
  type        = list(string)
  default     = []

  validation {
    condition     = alltrue([for user in var.viewer_user_oids : startswith(user, "o:::user:")])
    error_message = "viewer_user_oids must be user OIDs (o:::user:<id>)."
  }

  validation {
    condition     = length(var.viewer_user_oids) == 0 || length(var.viewer_group_oids) > 0
    error_message = "viewer_user_oids needs viewer_group_oids: while Everyone has Viewer, a separate user grant is not used."
  }
}

variable "acl_environments" {
  description = "Values of the environment tag whose datasets get an ACL. Add dev to cover the Dev-tagged datasets in the Prod tenant."
  type        = list(string)
  default     = ["prod"]

  validation {
    condition     = contains(var.acl_environments, "prod") && alltrue([for environment in var.acl_environments : contains(["prod", "dev"], environment)])
    error_message = "acl_environments must contain prod and may add only dev."
  }
}

variable "named_editor_grants" {
  description = "Editor grants for named owners (a person's user OID) on single ACL datasets, approved one by one (for example the owner of a dataset built in the UI)."
  type = list(object({
    dataset_key = string
    subject     = string
  }))
  default = []

  validation {
    condition     = alltrue([for grant in var.named_editor_grants : can(regex("^o:::user:[0-9]+$", grant.subject))])
    error_message = "Each named_editor_grants subject must be one user OID (o:::user:<id>), not a group."
  }

  validation {
    condition = alltrue([
      for grant in var.named_editor_grants :
      contains(var.acl_environments, try(var.managed_datasets[grant.dataset_key].object_tags["environment"], ""))
    ])
    error_message = "Each named_editor_grants dataset_key must be a managed_datasets key that gets an ACL."
  }

  validation {
    condition     = length(distinct([for grant in var.named_editor_grants : "${grant.dataset_key}/${grant.subject}"])) == length(var.named_editor_grants)
    error_message = "named_editor_grants must not name the same owner twice on one dataset."
  }
}

variable "owner_group_oids" {
  description = "Groups that may own a managed object as an editor (editor_oids), in addition to named users. Prod: only the Creator SSO group."
  type        = list(string)
  default     = []

  validation {
    condition = alltrue([
      for group in var.owner_group_oids :
      startswith(group, "o:::rbacgroup:") && !contains([var.everyone_group_oid, var.writer_group_oid], group)
    ])
    error_message = "Each owner_group_oids entry must be a group that is not Everyone or the writer group."
  }
}

variable "managed_objects" {
  description = "Dashboards, worksheets, monitors and datastreams (o:::dashboard:, o:::worksheet:, o:::monitor: or o:::datastream:<id>) that get an authoritative ACL with the human viewer set (Stage 3b batch 6). Each object's named owners (editor_oids, user OIDs) keep Editor; viewer_oids adds team service account groups as Viewer."
  type = map(object({
    oid         = string
    editor_oids = optional(list(string), [])
    viewer_oids = optional(list(string), [])
  }))
  default = {}

  validation {
    condition     = length(var.managed_objects) == 0 || length(var.viewer_group_oids) > 0
    error_message = "managed_objects needs viewer_group_oids: an object ACL never gives Everyone a grant."
  }

  validation {
    condition = alltrue([
      for object in values(var.managed_objects) : can(regex("^o:::(dashboard|worksheet|monitor|datastream):[0-9]+$", object.oid))
    ])
    error_message = "Each managed_objects oid must be o:::dashboard:<id>, o:::worksheet:<id>, o:::monitor:<id> or o:::datastream:<id> (not o:::monitorv2:)."
  }

  validation {
    condition = alltrue([
      for object in values(var.managed_objects) :
      alltrue([for editor in object.editor_oids : can(regex("^o:::user:[0-9]+$", editor)) || contains(var.owner_group_oids, editor)]) &&
      length(distinct(object.editor_oids)) == length(object.editor_oids)
    ])
    error_message = "Each managed_objects editor_oids entry must be one user OID (o:::user:<id>) or one of owner_group_oids, each once."
  }

  validation {
    condition = alltrue(flatten([
      for object in values(var.managed_objects) : [
        for viewer in object.viewer_oids :
        startswith(viewer, "o:::rbacgroup:") && !contains(concat([var.everyone_group_oid, var.writer_group_oid], var.viewer_group_oids), viewer)
      ]
    ]))
    error_message = "Each managed_objects viewer_oids entry must be a group that is not Everyone, the writer or a viewer group."
  }
}
