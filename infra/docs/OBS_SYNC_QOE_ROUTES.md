# Snowflake-to-Observe Sync (`OBS_SYNC`) QoE v2 route datasets

## Status and scope

This is local Terraform wiring for four QoE v2 DEV route datasets in Observe tenant `000000000000`. The route switch is disabled by default. This change does not create a token, datastream ACL, sender, Snowflake task, schedule, ingestion call, or monitor, and it has not been applied or accepted by native OPAL execution.

The S1 contract in `observe_publish/contracts.py` is the route and source-table authority:

| Route | Fixed Snowflake source | Observe dataset |
|---|---|---|
| `site_qoe` | `NETOPS_DB.TELEMETRY_STG.QOE_V2_SITE_QOE` | `SDWAN/QoE/V2_Site_Score/Dev` |
| `component_score` | `NETOPS_DB.TELEMETRY_STG.QOE_V2_COMPONENT_SCORE` | `SDWAN/QoE/V2_Component_Score/Dev` |
| `edge_score` | `NETOPS_DB.TELEMETRY_STG.QOE_V2_EDGE_SCORE` | `SDWAN/QoE/V2_Edge_Score/Dev` |
| `path_score` | `NETOPS_DB.TELEMETRY_STG.QOE_V2_PATH_SCORE` | `SDWAN/QoE/V2_Path_Score/Dev` |

Each curated dataset reads the datastream-owned backing dataset exported by S5a as `module.snowflake_publish.datastream_dataset_oid`. It does not create or separately manage the backing dataset. The Terraform route descriptions mirror the fixed S1 source-table names for lineage clarity; they are not a second source selector.

Each route dataset has a `5m0s` freshness target and tags `team=sdwan`, `product=qoe`, `environment=dev`. This is a five-minute design target, not evidence that an upstream five-minute producer or delivery path is running. Multi-TB/day remains future capacity design and validation, not achieved throughput.

## Disabled-by-default controls

Root inputs `obs_sync_qoe_v2_routes_enabled` and `obs_sync_observe_dev_token_id` default to `false` and `null`. The direct `observe_dataset.qoe_v2_route_datasets` collection creates no route datasets unless the switch is enabled. The root wiring supplies the S5a backing dataset OID, and enabling also requires a valid nonsecret token ID. The token ID follows the standard datastream token ID contract (`^ds[0-9A-Za-z]{10,64}$`); a full `id:secret` token or arbitrary string is rejected. The OPAL string literal is produced with Terraform `jsonencode`; there is no token resource, secret lookup, dummy active token, or full secret value in Terraform.

The OPAL pipeline first filters the Observe-authenticated `DATASTREAM_TOKEN_ID` and only then filters the body envelope's `environment` and fixed `route`. Body filters are not an authentication boundary. The route pipelines use `EXTRA.environment`, `EXTRA.route`, and the S1 envelope's `tick_end_utc`, `context`, `values`, `event_id`, and `payload_hash`; they do not depend on the stale `EXTRA.path` route assumption. Confirm the exact raw-field binding from authenticated Observe metadata before go-live; Terraform mocks do not establish that the binding compiles or that the field is populated.

The projections cast S1 scalar values to `string`, `float64`, `int64`, or `bool`. `logical_key` and the selected array/map values are emitted as JSON strings because Observe datasets do not accept a bare VARIANT column in the local precedent (`infra/docs/CONTROLUP.md`). The output fields retain the selected S1 values; component evidence and unreviewed fields are not added.

The serialized `tick_end_utc` is parsed as an ISO timestamp with its explicit `Z`. The S1 serializer requires a timezone-aware timestamp or the explicit `source_ntz_as_utc` opt-in; this Terraform does not guess a timezone from Snowflake NTZ. OPAL uses the repository's `make_event` then `set_timestamp options(max_time_diff:1h)` pattern. It deduplicates only `event_id, payload_hash`, the exact retry identity. It does not rank revisions, choose correction precedence, or union incompatible revisions.

The one-hour Observe event window is not the sender's late-record policy. The planned sender must quarantine ticks older than 50 minutes and report them rather than claim successful delivery. This Terraform does not filter late rows to make the stream appear healthy. Native OPAL compilation, wrong-token rejection, and acceptance of the intended older-than-50-minute cases inside the one-hour event window remain explicit live approval gates; no such acceptance is claimed here.

## RBAC, monitors, and go-live gates

When enabled, the four dataset IDs are added conditionally to the existing `sdwan_qoe.dataset_access_targets` output. The root shared dataset-access map consumes that output. With the default switch off, no route ID enters that RBAC target list. Enabling would make the route datasets eligible for the repository's existing dataset grants, so the resulting plan and access decision require separate review before any apply. No grant, editor identity, Observe ACL, guard allowlist, or source owner status is changed here. The S5a stream owner row remains `proposed`.

No per-route freshness monitors are created. The S5a stream baseline remains at its existing five-minute cadence, zero maximum lag and zero volume bands, pending go-live evidence. Per-route monitor drafts remain deferred to the reviewed cadence/volume policy.

Before go-live, reviewers still need native OPAL compilation and field-schema confirmation, wrong-token rejection, the older-50-minute/one-hour event-window acceptance test, source capture and four-table completeness proof, an operating five-minute producer, and a separate RBAC/monitor decision. Local Terraform and Python mocks verify configuration shape only; they do not prove live delivery, end-to-end freshness, or capacity.
