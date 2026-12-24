variable "group_name" {
  description = "Display name of the RBAC group as it appears in the Observe UI."
  type        = string
}

variable "description" {
  description = "Optional human-readable description for the group."
  type        = string
  default     = ""
}

variable "roles" {
  description = <<-DESC
    Workspace-wide observe_grant roles for the group, one unqualified grant each
    (for example administrator, dashboard_creator, dataset_creator). Empty
    (default) creates no workspace grant. Object roles such as dataset_viewer
    need an object and belong in an observe_resource_grants outside this module.
  DESC
  type        = set(string)
  default     = []
}

variable "member_emails" {
  description = "List of Observe user emails to add to the group. Each user must already exist in the Observe instance."
  type        = list(string)
  default     = []
}

variable "manage_members" {
  description = <<-DESC
    When true, this module manages group membership from member_emails (Terraform
    adds AND removes members to match the list). When false (default), membership
    is left unmanaged so an omitted or empty member_emails cannot remove existing
    members after a group import. Set to true only for a group whose membership
    this configuration should own end-to-end.
  DESC
  type        = bool
  default     = false
}
