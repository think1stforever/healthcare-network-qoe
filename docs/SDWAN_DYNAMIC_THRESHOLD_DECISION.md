# SD-WAN Dynamic Latency Thresholds: Decision Record

**Status:** Reference decision template (pending local calibration and owner review).
**Date:** 2025-01-20 *(illustrative date)*.
**Scope:** Four dynamic-threshold design choices for latency scoring, plus a fifth item covering the `any()` aggregate in legacy path metrics.
**Data test:** Synthetic illustrative scenario (`2025-01-08` to `2025-01-16`, `INC-EXAMPLE-01`).

> [!IMPORTANT]
> **Illustrative values — calibrate against your own traffic:** All sample counts, percentages, latency quantiles, credit estimates, and alarm rates below are **synthetic illustrative examples** demonstrating trade-offs between candidate rules — **not** production benchmarks from a live healthcare fleet. Re-run the comparison against your own trailing baseline before ratifying thresholds.

## 1. Decisions

Each item evaluates (a) QoE v2, and (b) graduated v1 static datasets until QoE v2 replaces them.

| # | Item | (a) QoE v2 | (b) Graduated v1 datasets | User-visible effect of (b) |
| ---: | --- | --- | --- | --- |
| 1 | Non-zero floor | **Accept**: sigma floor `max(sigma, 2 ms, 10% of the center)`; a series without a baseline gets no relative score (absolute layer only). | **Reject (no change)**: graduated datasets use static thresholds only. | None on primary link-score gauges. Legacy WIP dashboards keep current behavior until deprecated. |
| 2 | Cap on the tail | **Accept**: robust baseline (median and `(p84-p16)/2`) and a cap at the class absolute Critical. **Reject** a separate winsorize step. | **Reject (no change)**, same reason. | None on primary link-score gauges. |
| 3 | Fair-to-Critical gap | **Accept** the QoE v2 form: relative deviation alone gives Fair at most; Critical comes only from the class absolute limit. **Reject** "3 sigma with a floored sigma" as the fix. | **Reject (no change)**, same reason. | None on primary link-score gauges. |
| 4 | Thresholds by traffic class | **Accept** class-specific absolute limits only. **Reject** class-specific relative multipliers. **Defer** the absolute latency values (follow-up F1). | **Reject (no change)**: static thresholds are already class-specific. | None on primary link-score gauges. |
| 5 | `any()` in legacy path metrics | **Accept** (already in QoE v2: explicit p50/p95/max per 5-minute bin). | **Accept** `any_not_null()` for graduated `SDWAN/QoE/Path_Metrics` in a separate PR. | Correlation route only: path latency TX and jitter rows appear consistently across paths; scores become deterministic. |

**Why (b) is "no change" for items 1 to 4.** The graduated datasets are the static link and path chains (`SDWAN/QoE/Link_Metrics`, `Link_Score/Dev`, `Path_Metrics`, `Path_Score/Dev`). They use static reference tables rather than dynamic thresholds. Regional gauges, impaired-site panels, grids, and tier counts read link scores (`41000012`, later `SDWAN/QoE/Link_Score/*`), not the legacy dynamic chain `41000013` -> `41000014` -> `41000015`.

**Illustrative readers of the dynamic rule (template inventory):**

| Object | Owner | Reads | Illustrative 30-day usage |
| --- | --- | --- | --- |
| Dashboard `SDWAN Path Metrics Dynamic Threshold` (`41000039`) | Network Engineer | `41000014` | Low (example: `~X` query credits) |
| Dashboard `SDWAN Path Metrics` (`41000037`) | Dashboard Owner | `41000017` (and static path score `41000011`) | Low (example: `~X` query credits) |
| Dashboard `QoE POC - INC-EXAMPLE-01 replay` (`41000042`) | QoE Replay Author | `41000014`, `41000015` | Minimal (example: `<1` query credit) |
| Monitor `Team/Path Latency Critical Deviation` (`41000041`), enabled | Dashboard Owner | `41000017` | Moderate monitor credits; no action rule |
| Monitor `Legacy/Path Latency Critical Deviation` (`41000040`), disabled | Platform | `41000017` | None |

**Effect of keeping the legacy formula for these readers.** On dynamic-threshold dashboards, any path with zero or null baseline thresholds scores Critical for any latency above 0 ms (in the illustrative scenario, a notable share of quiet BAU ticks have Fair = 0 and many newly established post-failover paths lack a 24-hour stddev). The Fair band nearly disappears (sub-millisecond gap), all traffic classes receive the same score, and `any()` drops non-null samples unpredictably. Follow-up F2 migrates these readers to QoE v2 outputs or deprecates them.

## 2. The Legacy Rule (OPAL Reference)

The legacy dynamic threshold dataset `SDWAN/WIP/QoE Thresholds` (`41000013`) defines:

```opal
filter in(metric, "vcePathRxAveLatency", "vcePathTxAveLatency")
make_col path_id: string(hash(concat_strings(string(labels.edge_name), string(labels.vcePathPeerName),
    string(labels.vcePathIfIntId), string(labels.vcePathGwAddr), string(labels.vcePathIp),
    string(labels.instance), string(labels.logical_id))))
timechart 1h, frame(back:24h),
  Voice_Fair: avg(value) + (2 * stddev(value)), Voice_Critical: avg(value) + (3 * stddev(value)),
  Video_Fair: avg(value) + (2 * stddev(value)), Video_Critical: avg(value) + (3 * stddev(value)),
  Transactional_Fair: avg(value) + (2 * stddev(value)), Transactional_Critical: avg(value) + (3 * stddev(value)),
  group_by(metric, path_id)
```

`41000014` scores each path value with `case(value <= Fair, 10, value < Critical, 5, true, 0)`. Jitter and loss use static rows from `Reference Tables/QoE Scores` (`41000008`). For each hour `H`, the threshold reads samples from `[H-24h, H)`.

This formula causes all four structural findings:

- **Zero thresholds.** A path reporting only 0 ms samples across 24 hours yields mean 0 and stddev 0, so Fair = Critical = 0; any later sample > 0 ms scores Critical.
- **Null thresholds.** A path with fewer than 2 samples in 24 hours has no stddev, and a new path after failover has no threshold row at all. Lookup returns null thresholds, null `metric_type`, and null `metric_direction`; the `case` falls through to 0 (Critical).
- **Tail sensitivity.** Mean and standard deviation have a breakdown point of 0: a single extreme sample can skew dynamic Critical into multi-second territory (Hampel 1974; Rousseeuw and Croux 1993).
- **Gap collapse.** Critical minus Fair is always 1 standard deviation (~1 ms on stable WAN paths).
- **No traffic-class separation.** Voice, Video, and Transactional receive identical values.

## 3. Published Standards & Literature

| Source | Key Finding | Used For |
| --- | --- | --- |
| IETF RFC 7679 (STD 81, 2016), sections 2 & 5 | One-way delay statistics are percentile, median, and minimum. Minimum reflects propagation delay; values above it show congestion. Exactly 0 ms readings reflect clock/measurement resolution effects. | Items 1, 2 |
| IETF RFC 6703 (2012), section 5.2 | Median is stable under outliers; min, max, and p95 add value; mean equals median only for symmetric distributions. | Item 2 |
| IETF RFC 5481 (2009) | Delay variation is referenced to minimum delay; a high percentile minus minimum summarizes spread robustly. | Item 2 |
| IETF RFC 7680 (STD 82, 2016), section 2.8.2 | A bound `Tmax` separates large finite delay from packet loss. | Item 2 |
| ITU-T G.114 (05/2003), section 4 | Below 150 ms one-way most applications have transparent interactivity; 400 ms must not be exceeded for general network planning. | Items 2, 4 |
| ITU-T G.107 (06/2015), clause 7, eq. 7-27 & Table 1 | Delay impairment `Idd` is 0 at or below `mT` (default 100 ms): small relative rises well below 100 ms (e.g., 5 -> 15 ms) do not impair voice. | Item 3 |
| ITU-T Y.1541 (12/2011), Table 1 | Mean IP packet transfer delay upper bounds: classes 0 & 2 = 100 ms; classes 1 & 3 = 400 ms; class 4 = 1 s; IPDV 50 ms for classes 0 & 1. | Item 4 |
| IETF RFC 4594 (2006), Figure 2 | Delay tolerance: Telephony "Very Low", Multimedia Conferencing "Very Low", Low-Latency Data "Low - Medium". | Item 4 |
| VeloCloud QoE defaults (Arista KB 475163) | Reference one-way latency Good / Critical starter cutoffs: Voice and Video 25 / 65 ms, Transactional 50 / 80 ms (verify current vendor docs). | Items 2, 4 |
| Hampel (1974), *JASA* 69:383-393; Rousseeuw & Croux (1993), *JASA* 88:1273-1283 | Standard deviation has breakdown point 0; median and MAD have 50%. | Items 1, 2 |
| Leys et al. (2013), *J. Exp. Soc. Psychol.* 49:764-766 | Use median and MAD rather than mean and standard deviation for outlier limits. | Item 2 |
| Hyndman & Fan (1996), *Am. Stat.* 50:361-365 | Definitions of sample quantiles (type 7 used in reference replay). | Replay method |
| NIST/SEMATECH e-Handbook, 1.3.5.6 & 1.3.5.17 | Robust measures of scale and modified z-score with MAD. | Items 1, 2 |
| Page (1954); Roberts (1959); Lucas & Saccucci (1990); NIST e-Handbook 6.3.2.3/4 | CUSUM and EWMA charts detect small persistent shifts better than single-sample Shewhart limits. | Items 2, 3 |
| Siffer et al. (2017), *KDD*, doi:10.1145/3097983.3098144 | Calibrate stream thresholds to target exceedance probability (EVT) rather than `mean + k * sigma`. | Item 2 |
| Bolot (1993), *SIGCOMM*; Paxson (1999), *IEEE/ACM ToN*; Hernandez & Phillips (2006), *IEE Proc. Commun.* | End-to-end delay distributions are right-skewed with heavy tails. | Item 2 |

## 4. Synthetic Scenario Summary *(illustrative placeholder — calibrate against your own traffic)*

Synthetic replay window: **10 example edges**, illustrative BAU week `2025-01-08T21:15Z` to `2025-01-15T21:15Z`, synthetic failover scenario `INC-EXAMPLE-01` from `2025-01-15T21:15Z` to `2025-01-16T04:15Z` (no real tenant counts or credits).

**Illustrative heavy-tailed BAU latency (5-minute samples):** e.g., p50 `~20 ms`, p95 `~50 ms`, p99 `~70 ms`, occasional transient spikes `> 150 ms`, plus a small share of exact `0 ms` readings from coarse polling resolution.

| Rule | Fair = 0 (BAU) | Critical Max | Gap p50 | Relative BAU Onset Rate | Relative Incident Behavior |
| --- | --- | --- | --- | --- | --- |
| `current` (`mean + 2/3 stddev`) | High (quiet links) | Unbounded (skewed by spikes) | Very narrow (`< 1 ms`) | High baseline noise | Flags heavily, dominated by null-stddev new paths |
| `floor` (item 1) | `0%` | Unbounded | Moderate (`~2–3 ms`) | Substantially lower | Null-stddev paths unscored instead of forced Critical |
| `robust` (items 1, 2) | `0%` | Lower than `current` | Moderate (`~2–3 ms`) | Higher than `floor` on heavy tails | Still needs Fair-only cap + sustain rule |
| `robust_cap` (items 1, 2, 4) | `0%` | Class cap (e.g., 65 / 80 ms) | Moderate (`~2–3 ms`) | Moderate-high | Caps tail distortion; narrow Fair-to-Critical band |
| `v2_crit_only` (items 1–4, v2 form) | `0%` | Class cap (e.g., 65 / 80 ms) | Wide (tens of ms) | Low-moderate, controlled | Cleanly separates relative drift (Fair) from absolute Critical |
| `v2_full_static` (3-level vendor Fair) | `0%` | Class cap (e.g., 65 / 80 ms) | Wide | Very high Fair churn | Static 25 ms Fair is often too tight as an upper limit on WAN links |

Key qualitative lessons (re-measure quantitatively on your own network):

- **Failovers create new path identities, not only slower old paths.** A path-label change after failover lacks 24 hours of history, so rules that treat missing stddev as Critical will flood alarms immediately during reroutes.
- **Robust scale alone does not suppress heavy-tail churn.** Pair median/quantile spread with the Fair-only relative rule, a multi-tick sustain rule (e.g., 2 consecutive ticks), and a rolling event-free baseline.
- **Vendor static "Fair" thresholds can be noisy as binary gates.** Validate your own baseline latency p50/p95 before adopting 25 ms as a hard upper bound for Good.

## 5. Item-by-Item Rationale

### Item 1: Non-Zero Sigma Floor

- **Problem.** Quiet links yield Fair = 0; new paths with `< 2` samples yield null stddev and fall through to Critical.
- **(a) QoE v2: Accept.** Use `sigma_eff = max(robust_sigma, 2 ms, 10% of median)` as a **starter default** (calibrate `sigma_floor_ms` and `sigma_floor_frac` to your fleet). Series with `< 6` samples (`baseline_ready = false`) skip the relative layer and use only the absolute layer.
- **(b) Graduated v1: Reject (no change).** Static reference tables are unaffected.

### Item 2: Cap on the Tail

- **Problem.** Mean and standard deviation respond unboundedly to single outliers.
- **(a) QoE v2: Accept** robust baseline (median and `(p84 - p16)/2`) plus a cap at the class absolute Critical (relative drift cannot exceed it). **Reject** a separate winsorization pass because quantiles already resist tail outliers.
- **(b) Graduated v1: Reject (no change).**

### Item 3: Fair-to-Critical Gap

- **Problem.** `1 * stddev` collapses to `~1 ms` on stable WAN circuits.
- **(a) QoE v2: Accept** Fair-only relative deviation: Critical comes strictly from the class absolute limit (aligned with ITU-T G.107 below 100 ms). **Reject** `"3 sigma with floored sigma"` because the gap stays only a few ms.
- **(b) Graduated v1: Reject (no change).**

### Item 4: Thresholds by Traffic Class

- **Problem.** Legacy dynamic formulas apply identical bounds to Voice, Video, and Transactional traffic.
- **(a) QoE v2: Accept** class-specific absolute limits (G.114, Y.1541, RFC 4594, vendor defaults). **Reject** class-specific relative multipliers (baseline deviation is a property of the path). **Defer** final numeric cutoffs to F1 (local calibration).
- **(b) Graduated v1: Reject (no change).**

### Item 5: `any()` in Legacy Path Metrics

- **Problem.** Legacy `SDWAN/WIP/QoE_PATH_RAW_METRICS` (`41000009`) uses `any(if(metric = "<name>", value, float64_null()))`, allowing `any()` to randomly select a null from another metric's row before `filter not is_null(value)` drops the sample. Repeated runs produce nondeterministic row counts (e.g., orders-of-magnitude variance on TX latency and jitter). Loss columns using `sum()` are unaffected.
- **(a) QoE v2: Accept** (no action; explicit `p50`, `p95`, and `max` aggregates already eliminate `any()`).
- **(b) Graduated v1: Accept** `any_not_null()` in `SDWAN/QoE/Path_Metrics` to match the link pipeline and yield deterministic row sets.

## 6. Expected Effect on Link-Score Views

Regional gauges, impaired-site panels, grids, and tier counts read link scores rather than path scores, so items 1–5 leave link-score views unchanged until QoE v2 replaces v1. Item 5 (b) stabilizes path-score correlation coverage and eliminates run-to-run nondeterminism.

## 7. Alignment with QoE v2

- Consistent with [`QOE_V2_SNOWFLAKE_DESIGN.md`](./QOE_V2_SNOWFLAKE_DESIGN.md): non-zero sigma floor, tail cap, Fair/Critical separation through absolute floors, class-specific knots, canonical path key, and no patching of v1 dynamic chains.
- Adds no universal constants: starter values (`2 ms`, `10%`, `+10 ms`, `×1.5`, 2-tick sustain, `25/65` and `50/80 ms`) must be calibrated in your parameter tables.

## 8. Follow-Ups (Template Checklist)

| # | Follow-Up | Suggested Owner |
| --- | --- | --- |
| F1 | Calibrate and ratify QoE v2 absolute latency limits per traffic class in parameter tables. | QoE owner & network team |
| F2 | Migrate legacy dynamic-threshold dashboards/monitors to QoE v2 outputs or deprecate them. | Platform lead & dashboard owners |
| F3 | Confirm whether `0 ms` path latency readings reflect polling/rounding artifacts on your SD-WAN platform. | Network team |
| F4 | Apply `any_not_null()` in `SDWAN/QoE/Path_Metrics`. | Platform lead |
| F5 | Maintain CI regression tests covering dynamic-threshold edge cases (zero/null baseline, failover paths, heavy tails). | Platform lead |

## 9. Review

- Local owner sign-off: **pending calibration** before enabling production alerts.
- Record revisions alongside your calibrated baseline evidence.

## 10. References

1. Almes, G., Kalidindi, S., Zekauskas, M., Morton, A. RFC 7679, *A One-Way Delay Metric for IP Performance Metrics (IPPM)*, STD 81, 2016. <https://www.rfc-editor.org/rfc/rfc7679>
2. Almes, G., Kalidindi, S., Zekauskas, M., Morton, A. RFC 7680, *A One-Way Loss Metric for IP Performance Metrics (IPPM)*, STD 82, 2016. <https://www.rfc-editor.org/rfc/rfc7680>
3. Morton, A., Ramachandran, G., Maguluri, G. RFC 6703, *Reporting IP Network Performance Metrics: Different Points of View*, 2012. <https://www.rfc-editor.org/rfc/rfc6703>
4. Morton, A., Claise, B. RFC 5481, *Packet Delay Variation Applicability Statement*, 2009. <https://www.rfc-editor.org/rfc/rfc5481>
5. Babiarz, J., Chan, K., Baker, F. RFC 4594, *Configuration Guidelines for DiffServ Service Classes*, 2006. <https://www.rfc-editor.org/rfc/rfc4594>
6. ITU-T Recommendation G.114 (05/2003), *One-way transmission time*. <https://www.itu.int/rec/T-REC-G.114-200305-I>
7. ITU-T Recommendation G.107 (06/2015), *The E-model: a computational model for use in transmission planning*. <https://www.itu.int/rec/T-REC-G.107-201506-I>
8. ITU-T Recommendation Y.1541 (12/2011), *Network performance objectives for IP-based services*. <https://www.itu.int/rec/T-REC-Y.1541-201112-I>
9. Arista Networks. *QoE Explained for the VeloCloud SD-WAN*, KB 475163. <https://www.arista.com/en/support/knowledge-base/475163-qoe-explained-for-the-velocloud-sd-wan>
10. Hampel, F. R. The influence curve and its role in robust estimation. *JASA* 69(346):383-393, 1974. doi:10.1080/01621459.1974.10482962
11. Rousseeuw, P. J., Croux, C. Alternatives to the median absolute deviation. *JASA* 88(424):1273-1283, 1993. doi:10.1080/01621459.1993.10476408
12. Leys, C., Ley, C., Klein, O., Bernard, P., Licata, L. Detecting outliers: Do not use standard deviation around the mean, use absolute deviation around the median. *J. Exp. Soc. Psychol.* 49(4):764-766, 2013. doi:10.1016/j.jesp.2013.03.013
13. Hyndman, R. J., Fan, Y. Sample quantiles in statistical packages. *The American Statistician* 50(4):361-365, 1996. doi:10.1080/00031305.1996.10473566
14. NIST/SEMATECH e-Handbook of Statistical Methods, sections 1.3.5.6, 1.3.5.17, 6.3.2.3, 6.3.2.4. <https://www.itl.nist.gov/div898/handbook/>
15. Page, E. S. Continuous inspection schemes. *Biometrika* 41(1/2):100-115, 1954. doi:10.1093/biomet/41.1-2.100
16. Roberts, S. W. Control chart tests based on geometric moving averages. *Technometrics* 1(3):239-250, 1959. doi:10.1080/00401706.1959.10489860
17. Lucas, J. M., Saccucci, M. S. Exponentially weighted moving average control schemes: properties and enhancements. *Technometrics* 32(1):1-12, 1990. doi:10.1080/00401706.1990.10484583
18. Siffer, A., Fouque, P.-A., Termier, A., Largouët, C. Anomaly detection in streams with extreme value theory. *KDD '17*, 1067-1075, 2017. doi:10.1145/3097983.3098144
19. Bolot, J.-C. End-to-end packet delay and loss behavior in the Internet. *SIGCOMM '93*, 289-298, 1993. doi:10.1145/166237.166265
20. Paxson, V. End-to-end Internet packet dynamics. *IEEE/ACM Transactions on Networking* 7(3):277-292, 1999. doi:10.1109/90.779192
21. Hernandez, J. A., Phillips, I. W. Weibull mixture model to characterise end-to-end Internet delay at coarse time-scales. *IEE Proceedings - Communications* 153(2):295, 2006. doi:10.1049/ip-com:20050335
