variable "team_object_tags" {
  description = "Owner metadata for the publisher module; the datastream resource itself has no Object Tags."
  type        = map(string)
  default     = {}

  validation {
    condition     = length(setsubtract(keys(var.team_object_tags), ["team", "product", "environment", "apm", "service_line"])) == 0
    error_message = "team_object_tags keys must conform to the Observe Object Tag standard (OBJECT_TAGS.md): allowed keys are team, product, environment, apm, service_line."
  }
}
