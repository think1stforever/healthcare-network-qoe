variable "name" {
  description = "Dataset name as it will appear in the Observe UI (e.g. \"Custom/Azure VM Errors\")."
  type        = string
}

variable "description" {
  description = "Human-readable description of the dataset purpose."
  type        = string
  default     = ""
}

variable "inputs" {
  description = "Map of input alias -> upstream dataset OID. Aliases are referenced inside the OPAL pipeline."
  type        = map(string)
}

variable "pipeline" {
  description = "OPAL pipeline string applied as the dataset's single stage."
  type        = string
}

variable "freshness" {
  description = "Optional freshness goal (Go duration string, e.g. \"5m\")."
  type        = string
  default     = null
}

variable "object_tags" {
  description = "Object Tag key/value pairs applied to the Observe Dataset."
  type        = map(string)
  default     = {}
}

variable "rematerialization_mode" {
  description = "Optional observe_dataset rematerialization_mode (rematerialize, skip_rematerialization or must_skip_rematerialization). Null keeps the provider default."
  type        = string
  default     = null
}
