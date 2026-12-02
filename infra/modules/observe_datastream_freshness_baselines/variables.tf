variable "label" {
  description = "Reference table label as <Package>/<Leaf>; Observe prepends the Reference Tables/ root."
  type        = string
}

variable "source_file" {
  description = "Path to the CSV that declares one row per monitored datastream."
  type        = string
}

variable "required_datastreams" {
  description = "Terraform-managed datastream names that must have a declared row before they go live."
  type        = list(string)
  default     = []
}