# Module: `observe_datastream_freshness_baselines`

Publishes the datastream baselines CSV as an Observe reference table. An
external freshness watchdog alerts from it, and the freshness dashboard reads
it at query time. Procedures and seeded values:
[`DATASTREAM_FRESHNESS.md`](../../docs/DATASTREAM_FRESHNESS.md).

## CSV columns

| Column | Meaning |
|---|---|
| `datastream` | Exact datastream name, the primary key. |
| `team` | Owning team key, shown as the alert's owner. |
| `expected_cadence_minutes` | How often the sender sends. Positive. |
| `max_lag_minutes` | Minutes without ingest before the freshness alert. `0` marks the datastream pending. |
| `min_volume_percent`, `max_volume_percent` | Volume band against the same hour yesterday and last week. `0` turns a direction off. |

The plan fails when the columns differ; a datastream is blank, padded with
spaces, or declared twice; a value is negative or not a number, or the cadence
is `0`; a `required_datastreams` name has no row; or a declared datastream that
Terraform does not manage is missing from the tenant.

## Inputs

| Name | Description | Type | Default |
|---|---|---|---|
| `label` | Reference table label as `<Package>/<Leaf>`. | `string` | - |
| `source_file` | Path to the baselines CSV. | `string` | - |
| `required_datastreams` | Terraform-managed datastream names that must have a row. | `list(string)` | `[]` |

## Outputs

| Name | Description |
|---|---|
| `dataset_oid` | OID of the reference table's dataset. |

## Tests

```bash
terraform -chdir=infra/modules/observe_datastream_freshness_baselines init -backend=false
terraform -chdir=infra/modules/observe_datastream_freshness_baselines test
```