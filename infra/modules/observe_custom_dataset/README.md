# Module: `observe_custom_dataset`
Thin wrapper around `observe_dataset` so every custom dataset built on
top of App-managed sources carries a consistent shape.
## Why
- Standardizes the custom dataset shape to include
  description, inputs map, and a single OPAL pipeline stage.
- Standardizes the "alias -> upstream OID" inputs convention so OPAL
  pipelines are portable across environments.
- Lets callers explicitly manage Observe Object Tag metadata alongside the
  Dataset definition.
## Usage
```hcl
module "azure_vm_errors" {
  source = "../modules/observe_custom_dataset"
  name        = "Custom/Azure VM Errors"
  description = "Filtered view of host logs containing error/fatal events."
  inputs = {
    "host_logs" = data.observe_dataset.host_logs.oid
  }
  object_tags = {
    environment = "prod"
  }
  pipeline = <<-OPAL
    filter body ~ /error|ERROR|FATAL/
  OPAL
}
```
The alias `host_logs` declared in `inputs` is what you reference inside
the OPAL pipeline.
## Inputs
| Name | Description | Type | Default | Required |
|---|---|---|---|---|
| `name` | Dataset name in the UI (e.g. `Custom/Azure VM Errors`). | `string` | - | yes |
| `description` | Human-readable description. | `string` | `""` | no |
| `inputs` | Map of input alias -> upstream dataset OID. | `map(string)` | - | yes |
| `pipeline` | OPAL pipeline string for the single stage. | `string` | - | yes |
| `freshness` | Optional freshness goal (Go duration, e.g. `5m`). | `string` | `null` | no |
| `object_tags` | Observe Object Tag key/value pairs for the Dataset. | `map(string)` | `{}` | no |

Use `object_tags` for Observe workspace metadata that belongs to the Dataset
object. These tags are distinct from `observe_correlation_tag` resources, which
relate columns across Datasets; the supplied map is managed authoritatively by
Terraform.

## Outputs
| Name | Description |
|---|---|
| `dataset_oid` | OID of the created dataset. |
| `dataset_id` | Numeric dataset ID. |
| `object_tags` | Object tags configured on the dataset. |
## Importing an existing custom dataset
```bash
terraform import 'module.azure_vm_errors.observe_dataset.this' \
  o:::dataset:<DATASET_ID>
```
## Do NOT use this module for App-managed datasets
`Host Explorer/*`, `Tracing/*`, `LLMExplorer/*` are managed by Observe
Apps. Reference them with `data.observe_dataset` only.