# Site and Link Health Datasets

Three curated Observe datasets present a unified health view per site, per SD-WAN link, and for shared non-site services so the Network Operations portal, Streamlit in Snowflake (`apps/netops_console/`), and read-only consumers share one consistent state model. Each source is evaluated against its own rolling baseline using the same rule parameters as its corresponding trend monitor.

| Dataset | Placeholder ID | Grain | Sources |
| --- | --- | --- | --- |
| `Observe_Platform/Health/Site_30m` | `41000111` | `site_code`, `source`, 30m | SD-WAN, ControlUp (failures, slow response, test count), Citrix (failed attempts, connected sessions), MS Teams, Wireless |
| `Observe_Platform/Health/Link_30m` | `41000111` *(companion)* | `edge_name`, `link`, 30m | SD-WAN links |
| `Observe_Platform/Health/Tenant_1h` | `41000111` *(companion)* | DNS `server`, 1h | DNS SERVFAIL (tenant-wide; no site code) |

Planned additions: Voice (compressed CUCM traces pending collector parsing), LAN (Catalyst Center / SolarWinds integration), and MassOutage (`41000112`) county/utility outage overlays.

- **Inputs (read-only):** `Observe_Platform/Trend/ControlUp_Test_30m`, `Observe_Platform/Trend/SDWAN_Link_30m`, `MS_Teams/Site_Quality_30m`, `Observe_Platform/Trend/Citrix_Attempts_30m` (`41000110`), `Observe_Platform/Trend/Citrix_Sessions_30m` (`41000109`), `Observe_Platform/Trend/Wireless_Site_30m`, `Infoblox/DNS/Server_1h`, `SDWAN/Sites`, and the slot baseline reference tables (`Baseline_Slots` and `Baseline_Slots_Wireless`, split because combined baselines exceed Observe's 9 MB upload limit).
- **Non-accelerated by design:** Queries run against accelerated 30m/1h trend summaries. Because Observe dataset transforms cannot invoke `query_end_time()`, read queries compute `complete` and `data_age_minutes` at query time from `bucket_end` and `ready_minutes`.

## State Rule

For rate/latency sources (higher is worse):

| State | Condition |
| --- | --- |
| `no_data` | `tests` < rule's `min_samples` (bucket skipped by monitor). Missing input buckets emit no row. |
| `bad` | `monitored = true`, slot baseline ready (not older than 3 days and `>= min_history_buckets`), and `value >= max(floor, baseline_factor * slot_p90 + delta_pct)`. |
| `degraded` | Not `bad`, baseline ready, dynamic limit (`baseline_factor * slot_p90 + delta_pct`) `> 0`, and `value >=` dynamic limit (above own normal, below floor or unmonitored). The static floor alone never marks a row `degraded`. |
| `ok` | All other rows (including sources without a ready baseline). |

For count sources (`count_low`: ControlUp test count, Citrix connected sessions — lower is worse), the dynamic limit is `baseline_factor * slot_p90 - delta_pct` (typically `0.5 * normal`) and `floor` is the minimum normal required to evaluate. Drops to zero stop emitting rows, so `data_age_minutes` grows and silent monitors catch full outages.

> A single `bad` row is one flagged bucket. Monitors fire only after `persistence_n` of the last `persistence_h` valid buckets are flagged.

### Rule Summary (Illustrative Starter Defaults — Tune to Your Fleet)

| Rule Key | Dataset | `source` | `min_samples` | Floor | `delta_pct` | Factor | `min_history_buckets` | `ready_minutes` | Metric |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `controlup_site_failure` | `Site_30m` | `controlup:<test_type>` | 6 | 25 | 10 | 1.0 | 8 | 110 | Failure % of custom-hive tests |
| `controlup_site_slow` | `Site_30m` | `controlup_slow:<net_http,net_ping>` | 6 | 50 | 0 | 1.5 | 8 | 110 | Max p95 latency (ms); floor 500 ms HTTP / 50 ms ping |
| `controlup_site_tests` | `Site_30m` | `controlup_tests:<test_type>` | 1 | 6 | 0 | 0.5 | 8 | 110 | Test count (lower is worse) |
| `sdwan_site_link_quality` | `Site_30m` | `sdwan:<latency,jitter,loss,qoe,down>` | 5 | 25 | 10 | 1.0 | 8 | 25 | % critical samples, QoE `< 8.5`, or down (cellular down excluded) |
| `ms_teams_site_poor_call` | `Site_30m` | `ms_teams:poor_call` | 5 | 25 | 10 | 1.0 | 8 | 150 | % Poor or Critical calls |
| `citrix_site_failure` | `Site_30m` | `citrix:citrix_connect` | 20 | 25 | 10 | 1.0 | 8 | 110 | % failed Citrix connection attempts |
| `citrix_site_sessions` | `Site_30m` | `citrix:citrix_sessions` | 1 | 20 | 0 | 0.5 | 8 | 20 | Connected Citrix sessions (lower is worse) |
| `wireless_site_health` | `Site_30m` | `wireless:<client,wireless_client,ap,wlc,network_device>` | 6 | 25 | 10 | 1.0 | 8 | 20 | % clients/devices not in good health |
| `sdwan_edge_link_quality` | `Link_30m` | per sub-type | 5 | 25 | 10 | 1.0 | 8 | 25 | % link samples vs. edge slot p90 |

### Unmapped / Non-Monitored Rows

Rows lacking a valid facility mapping are retained with `monitored = false` (never marked `bad`):

| Source | Condition | `site_code` |
| --- | --- | --- |
| ControlUp | Cloud hive | `cloud` |
| ControlUp | Custom hive without site | `unmapped` |
| Citrix | Home, public, or VPN client IP | `unmapped` |
| Wireless | Missing site code | `unmapped` |
| MS Teams | Shared services or partner site | site code (`monitored = false`) |
| SD-WAN link | Standby backup or cellular link without state | site code (`counted = false`, `monitored = false`) |

## Key Fields

- **`Observe_Platform/Health/Site_30m` (`41000111`):** `_c_valid_from`, `_c_valid_to`, `bucket_end`, `site_code`, `region`, `source`, `sub_type`, `rule_key`, `monitored`, `tests`, `failures`, `value`, `unit` (`%`/`ms`/`count`), `baseline_value`, `slot_history`, `baseline_ready`, `floor`, `threshold`, `state` (`ok`/`degraded`/`bad`/`no_data`), `ready_minutes`.
- **`Observe_Platform/Health/Link_30m`:** `_c_valid_from`, `_c_valid_to`, `bucket_end`, `edge_name`, `link`, `site_code`, `region`, `link_kind` (`Broadband`/`MPLS`/`Cellular`/`Satellite`), `link_role` (`active`/`standby`/`cellular_no_state`), `counted`, `samples`, `{latency,jitter,loss}_critical_samples`, `qoe_low_samples`, `state_samples`, `down_samples`, `latency_p95_ms`, `jitter_avg_ms`, `loss_max_pct`, `link_qoe_avg`, `{latency,jitter,loss,qoe,down}_state`, `state`, `edge_flagged`, `ready_minutes`.
- **`Observe_Platform/Health/Tenant_1h`:** `_c_valid_from`, `_c_valid_to`, `bucket_end`, `server`, `source` (`dns:servfail`), `tests`, `failures`, `value`, `unit` (`%`), `floor` (`10`), `min_samples` (`10000`), `state` (`bad`/`ok`/`no_data`), `ready_minutes`.

## Read Access & Sample Export Query

Consumers authenticate with dedicated read-only `api:read` service accounts (`svc-portal-query`, documented in [`TEAM_SERVICE_ACCOUNTS.md`](./TEAM_SERVICE_ACCOUNTS.md)). Tokens live strictly in Key Vault (`observe-api-token`) and never in code or logs.

```bash
curl -s "https://000000000000.observeinc.com/v1/meta/export/query?interval=6h" \
  -H "Authorization: Bearer 000000000000 ${OBSERVE_API_TOKEN}" \
  -H "Content-Type: application/json" -H "Accept: text/csv" \
  -d '{"query":{"stages":[{"input":[{"inputName":"health","datasetId":"41000111"}],
  "stageID":"main","pipeline":"make_col complete:bucket_end <= query_end_time() - duration_min(ready_minutes), data_age_minutes:(query_end_time() - bucket_end) / 1m\nfilter complete\nmake_col newest:window(max(bucket_end), group_by(site_code, source))\nfilter bucket_end = newest\npick_col _c_valid_from, _c_valid_to, site_code, region, source, state, value, baseline_value, threshold, data_age_minutes"}]}}'
```

## Multi-Vendor Portability

Each `source` prefix represents a pluggable telemetry domain (SD-WAN, wireless, DEX/VDI, collaboration call records, DNS, facility power). See the [Pluggable Multi-Vendor Matrix](../../docs/ARCHITECTURE_AND_SCORING.md#2-pluggable-multi-vendor-source--platform-matrix) for interchangeable vendor feeds.
