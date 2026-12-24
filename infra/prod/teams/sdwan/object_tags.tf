variable "team_object_tags" {
  description = "Team-owned Observe Object Tags merged onto the platform baseline for every dataset in this module. Keys must conform to the Observe Object Tag standard (OBJECT_TAGS.md)."
  type        = map(string)
  default     = {}

  validation {
    condition     = length(setsubtract(keys(var.team_object_tags), ["team", "product", "environment", "apm", "service_line"])) == 0
    error_message = "team_object_tags keys must conform to the Observe Object Tag standard (OBJECT_TAGS.md): allowed keys are team, product, environment, apm, service_line."
  }
}
