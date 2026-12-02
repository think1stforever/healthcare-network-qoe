# SD-WAN dynamic latency thresholds: decision record

**Status:** Proposed. Waiting for review by QoE Calculation Owner (QoE v2 calculation owner). The QoE owner makes the decisions; this
record gives the evidence and a recommendation for each item.
**Date:** 2026-10-20.
**Scope:** the four dynamic-threshold changes identified during earlier latency threshold validation, plus a fifth item (the `any()` aggregate in the legacy WIP path metrics) found during static-chain graduation.
**Data test:** internal simulation summary (archived).

## 1. Decisions

Each item has two decisions: (a) for QoE v2, and (b) for the graduated v1 datasets that Vendor Portal stage and prod read
until QoE v2 replaces them (after 2026-12-11).

| # | Item | (a) QoE v2 | (b) Graduated v1 datasets | User-visible effect of (b) |
|---:|---|---|---|---|
| 1 | Non-zero floor | **Accept**: sigma floor `max(sigma, 2 ms, 10% of the center)`; a series without a baseline gets no relative score (absolute layer only). | **Reject (no change)**: the graduated datasets use static thresholds only. | None on Vendor Portal: no Vendor Portal gauge reads the dynamic thresholds. The WIP dashboards keep the current behavior until F2. |
| 2 | Cap on the tail | **Accept**: robust baseline (median and `(p84-p16)/2`) and a cap at the class absolute Critical. **Reject** a separate winsorize step. | **Reject (no change)**, same reason. | None on Vendor Portal (see F2). |
| 3 | Fair-to-Critical gap | **Accept** the QoE v2 form: relative deviation alone gives Fair at most; Critical comes only from the class absolute limit. **Reject** "3 sigma with a floored sigma" as the fix. | **Reject (no change)**, same reason. | None on Vendor Portal (see F2). |
| 4 | Thresholds by traffic class | **Accept** class-specific absolute limits only. **Reject** class-specific relative multipliers. **Defer** the absolute latency values (follow-up F1). | **Reject (no change)**: the static thresholds are already class-specific. | None on Vendor Portal (see F2). |
| 5 | `any()` in the WIP path metrics | **Accept** (already in QoE v2: explicit p50/p95/max per 5-minute bin). | **Accept** `any_not_null()` for the graduated `SDWAN/QoE/Path_Metrics`, in a separate PR after this review. | Correlation route only: path latency TX and jitter rows appear for all paths; scores become repeatable. No change to the regional gauges, the grid or the tiers. |

**Why (b) is "no change" for items 1 to 4.** The graduated datasets are the static link and path chains
(`SDWAN/QoE/Link_Metrics`, `Link_Score/Dev`, `Path_Metrics`, `Path_Score/Dev`). They use the static reference
tables, not the dynamic thresholds. Vendor Portal regional gauges, the Impaired Sites box, the grid and
the tier counts read the link scores (`41000012`, later `SDWAN/QoE/Link_Score/*`). No Vendor Portal component reads the
dynamic chain `41000013` → `41000014` → `41000015` (see internal dashboard build guide). A change to the dynamic thresholds therefore removes no visible fault on the Vendor Portal gauges. The dynamic
chain stays in WIP and goes with the WIP deprecation (follow-up F2).

**Other readers of the dynamic rule (outside Vendor Portal).** A read-only check (GraphQL `dashboardSearch`,
`searchMonitorV2`, `monitorsInWorkspace` and dataset inputs) found these readers of `41000013`,
`41000014`, `41000015` and of `41000017` (the `SDWAN/WIP/BranchPath Latency Deviations` dataset, which uses the same
mean + 2/3 sigma rule with a 6-hour window), matching the WIP reader inventory. Use is measured from Observe Usage Metrics (`41000038`) and system `billing_query_dashboard`:

| Object | Owner | Reads | Use in the last 30 days |
|---|---|---|---|
| Dashboard `SDWAN Path Metrics Dynamic Threshold` (`41000039`) | Network Engineer (edited by Dashboard Owner) | `41000014` | 25.82 query credits, 4 days. |
| Dashboard `SDWAN Path Metrics` (`41000037`) | Dashboard Owner | `41000017` (and the static path score `41000011`) | 26.21 query credits, 3 days. |
| Dashboard `QoE POC - INC0010001 replay (v1 + features) [dev]` (`41000042`) | QoE Replay Author | `41000014`, `41000015` | 0.23 query credits, 1 day. |
| Monitor `Team/Path Latency Critical Deviation` (`41000041`), enabled | Dashboard Owner | `41000017`, two sites | 32.59 monitor credits; alerts without an action rule. |
| Monitor `Legacy/Path Latency Critical Deviation` (`41000040`), disabled | Former Engineer | `41000017` | None. |

No other dataset reads the chain, except the two internal monitor datasets of `41000017`. `41000017` itself costs
9.27 transform credits per day. The other WIP readers in that list
(`SDWAN Edge QoE`, `SDWAN Link Metrics`, `Main Dashboard - Legacy WIP`) read the static
link or path scores, not the dynamic rule; items 1 to 4 do not affect them.

**User-visible effect of keeping the current formula for these readers.** On `SDWAN Path Metrics Dynamic Threshold`
and the dev replay dashboard, a path with zero or null thresholds shows Critical for any value above 0 ms (Fair = 0
in 11.63% of BAU threshold ticks; 53.16% of the primary-site impact ticks in INC0010001 have no 24-hour stddev and
score Critical). Fair is almost absent (gap p50 0.5 ms), every traffic class shows the same score, and the path
scores come from the `any()` subset (2% of TX latency). `SDWAN Path Metrics` reads `41000017`, which uses the same
mean + 2/3 sigma rule on a 6-hour window. The monitor raises Error alerts when a value is above the mean + 3 sigma of
the previous 6 hours; nobody gets them, but they are in the alert list. Follow-up F2 moves these readers to the QoE v2
output or gives them a minimal fix in the WIP deprecation plan.

## 2. The current rule (closes G-001)

This closes the open baseline OPAL gap (G-001). The GraphQL dataset definition of `SDWAN/WIP/QoE Thresholds` (`41000013`) has this latency stage:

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

`41000014` scores each path value with `case(value <= Fair, 10, value < Critical, 5, true, 0)`. Jitter and loss use
the static rows of `Reference Tables/QoE Scores` (`41000008`). The data test reproduces 750 of 750 comparable
`41000013` rows (Fair and Critical both within 0.5 ms; p95 Fair difference 0.00 ms) when the window is the previous
24 full hours. So the threshold of hour H uses the samples of `[H-24h, H)`.

This one formula causes all four open findings:

- **Zero thresholds.** A path with only 0 ms samples in 24 hours has mean 0 and stddev 0, so Fair = Critical = 0.
  Any later value above 0 ms is Critical.
- **Null thresholds.** A path with fewer than 2 samples in 24 hours has no stddev, and a new path has no threshold
  row at all. The lookup in `41000014` then gives null thresholds and a null `metric_type` and `metric_direction`;
  the `case` falls through and the value scores 0. `41000015` (minimum per path and 5 minutes) and the dashboard
  `SDWAN Path Metrics Dynamic Threshold` (no `metric_type` filter) show these rows as Critical. In the data test
  report, 78.28%, 80.15% and 44.47% of the primary-site latency scores of `41000014` are Critical in the 23:00Z hour,
  against 0.33% to 2.92% in the two hours before; a read-only check of `41000015` gives the same jump.
- **Tail.** The mean and the standard deviation have a breakdown point of 0: one extreme sample can move them by any
  amount (Hampel 1974; Rousseeuw and Croux 1993). The earlier report found a dynamic Critical of 3,085 ms (RX).
- **Gap.** Critical minus Fair is always 1 standard deviation. For a stable path this is about 1 ms.
- **Class.** All three classes get the same value.

## 3. Published evidence

| Source | What it says | Used for |
|---|---|---|
| IETF RFC 7679 (STD 81, 2016), sections 2 and 5 | The defined one-way delay statistics are percentile, median and minimum. The minimum shows propagation and transmission delay; values above it show congestion. | Items 1, 2: use median or quantiles, not the mean. A one-way WAN delay of exactly 0 ms is below any propagation delay, so a 0 ms reading is a resolution or collection effect (inference). |
| IETF RFC 6703 (2012), section 5.2 | The median is stable with outliers; the minimum, maximum and 95th percentile add value; mean and median are equal only for symmetric distributions. | Item 2. |
| IETF RFC 5481 (2009) | Delay variation is referenced to the minimum delay; a high percentile (99.9th) minus the minimum is a useful summary. | Item 2: quantile-based spread. |
| IETF RFC 7680 (STD 82, 2016), section 2.8.2 | A threshold `Tmax` separates a large finite delay from loss, and it must be reported. | Item 2: above a stated bound, delay is a failure, not a new baseline. |
| ITU-T G.114 (05/2003), section 4 | Below 150 ms one-way (mouth to ear) most applications have transparent interactivity; 400 ms must not be exceeded for general network planning. There is no agreed delay model for non-speech applications. | Items 2, 4: absolute limits per application. |
| ITU-T G.107 (06/2015), clause 7, equation 7-27 and Table 1 | The delay impairment `Idd` is 0 when the absolute delay is at or below `mT`; the default `mT` is 100 ms. | Item 3: a relative rise far below 100 ms (for example 5 to 15 ms) does not impair voice, so relative deviation alone must not give Critical. |
| ITU-T Y.1541 (12/2011), Table 1 | Upper bound on mean IP packet transfer delay: class 0 (real-time, jitter-sensitive, high interaction) 100 ms; class 2 (transaction data, highly interactive) 100 ms; classes 1 and 3 400 ms; class 4 1 s. IPDV bound 50 ms for classes 0 and 1. | Item 4: class-specific absolute objectives. |
| IETF RFC 4594 (2006), Figure 2 | Delay tolerance: Telephony "Very Low", Multimedia Conferencing "Very Low", Low-Latency Data "Low - Medium". | Item 4. |
| VeloCloud QoE defaults (Arista knowledge base article 475163, "QoE Explained for the VeloCloud SD-WAN") | One-way latency Good / Critical: Voice and Video 25 / 65 ms, Transactional 50 / 80 ms. The page did not render for an automated read on 2026-10-20; the values are equal to `41000008`. | Items 2, 4: the v1 static reference. |
| Hampel (1974), JASA 69:383-393; Rousseeuw and Croux (1993), JASA 88:1273-1283 | The standard deviation has breakdown point 0; the median and the MAD have 50%. | Items 1, 2. |
| Leys et al. (2013), J. Exp. Soc. Psychol. 49:764-766 | Use the median and the MAD, not the mean and the standard deviation, for outlier limits. | Item 2. |
| Hyndman and Fan (1996), Am. Stat. 50:361-365 | Definitions of sample quantiles. | The data test uses their type 7. |
| NIST/SEMATECH e-Handbook, 1.3.5.6 and 1.3.5.17 | Robust measures of scale; modified z-score with the MAD for outliers. | Items 1, 2. |
| Page (1954), Biometrika 41:100-115; Roberts (1959), Technometrics 1:239-250; Lucas and Saccucci (1990), Technometrics 32:1-12; NIST e-Handbook 6.3.2.3 and 6.3.2.4 | CUSUM and EWMA charts find small persistent shifts better than a per-sample (Shewhart) limit. | Items 2, 3: the WIP rule is a per-sample limit. QoE v2 adds a sustain rule, EWMA and CUSUM; the data test counts 2-tick onsets. |
| Siffer et al. (2017), KDD, doi:10.1145/3097983.3098144 | Stream thresholds set from a target exceedance probability (extreme value theory), not from mean + k sigma. | Item 2: calibrate to a false-alarm rate, as QoE v2 does for M1 and BOCPD. |
| Bolot (1993), SIGCOMM; Paxson (1999), IEEE/ACM ToN 7:277-292; Hernandez and Phillips (2006), IEE Proc. Commun. 153:295 | Measurement studies of end-to-end delay: the distribution is right-skewed with occasional large values; Hernandez and Phillips model it with a Weibull mixture. | Item 2: heavy tails. Our BAU data agree (section 4). |

All DOIs were checked against Crossref on 2026-10-20. The RFC and ITU-T texts were read from rfc-editor.org and itu.int.

## 4. Data test summary

Scope: 11 INC0010001 edges, 6,033 path-direction series, 4,688,179 latency samples, BAU week
2026-09-08T21:15Z to 2026-09-15T21:15Z, incident 2026-09-15T21:15Z to 2026-09-16T04:15Z.

**Heavy tail in BAU (5-minute values).** p50 22 ms, p95 48 ms, p99 66 ms, p99.9 140 ms, max 535 ms. 17.66% of the
samples are exactly 0 ms.

**Query cost.** 85 read-only export requests (including the parity re-runs after review). System `billing_adhocquery`
shows 2.711 query credits for 81 of the 84 measured query IDs (the latest requests were not yet billed).

| Rule | Fair = 0 (BAU) | Critical max | Gap p50 | BAU non-Good onsets / 100 path-days | BAU Critical onsets / 100 path-days | BAU site onsets (11 sites, 7 days) | Impact Critical, primary, Voice | First site flag, primary (Voice) |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| `current` | 11.63% | 502 ms | 0.5 ms | 101.8 | 62.8 | 2 | 53.49% | MECLIN5 23:15Z, MECLIN6 23:15Z, MECLIN7 23:45Z |
| `floor` (1) | 0% | 502 ms | 2.4 ms | 39.6 | 21.0 | 0 | 0.11% (53.16% no score) | none |
| `robust` (1, 2) | 0% | 358 ms | 2.2 ms | 64.7 | 43.9 | 0 | 0.29% (53.16% no score) | none |
| `robust_cap` (1, 2, 4) | 0% | 65 / 80 ms | 2.2 ms | 97.6 | 83.9 | 0 | 10.65% (53.16% no score) | MECLIN6 00:05Z |
| `v2_crit_only` (1-4, v2 form) | 0% | 65 / 80 ms | 32 / 47 ms | 75.3 | 50.7 | 0 | 38.91% | MECLIN6 23:15Z |
| `v2_full_static` | 0% | 65 / 80 ms | 40 / 47 ms | 437.6 | 50.7 | 147 | 38.91% | all three |

Notes:

- **The incident signal is new paths, not slower old paths.** In the impact phase only 6 of 2,750 primary
  path-direction ticks are at 2x or more of the series BAU median. 1,462 ticks come from series with fewer than
  6 samples in the previous 24 hours (new path label sets, for example after a failover). 777 of them are at or
  above 65 ms. The `current` rule flags the primary sites mainly because null thresholds give Critical (53.16% of
  the impact ticks have no 24-hour stddev). The same effect adds Critical ticks in the BAU week (0.25% of BAU ticks
  have no stddev). The QoE v2 evidence puts the B9 latency lead at 23:15Z, 23:15Z and 23:20Z; `v2_crit_only` flags
  MECLIN6 at 23:15Z.
- **Robust statistics alone add BAU alarms.** On heavy-tailed BAU data a robust scale marks real tail samples as
  deviations (`robust` 64.7 onsets against `floor` 39.6). QoE v2 must pair the robust baseline with the Fair-only
  relative rule, the sustain rule and the 7-day event-free baseline that its design already has.
- **The static Fair is not usable as an upper limit.** With `v2_full_static`, 34.37% of BAU Voice ticks are Fair and
  there are 147 site onsets in 7 days, because 39.80% of BAU ticks are at or above 25 ms.

## 5. Items

### Item 1: non-zero floor

- **Finding.** 11.63% of BAU threshold ticks have Fair = 0 in the test sample (fleet: 28,416 of 718,730 RX rows in the
  earlier report). Null thresholds (fewer than 2 samples) also give Critical.
- **(a) QoE v2: Accept.** Use `sigma_eff = max(robust sigma, 2 ms, 10% of the median)` (the QoE v2 `sigma_floor_ms`
  and `sigma_floor_frac` values). A series with fewer than 6 samples (or v2 `baseline_ready = false`) gets no relative
  score and only the absolute layer, as the QoE v2 design states. Effect in the test: no Fair = 0, BAU non-Good
  onsets 101.8 → 39.6 per 100 path-days.
- **(b) Graduated v1: Reject (no change).** Not applicable to the static chains.

### Item 2: cap on the tail

- **Finding.** Mean and standard deviation follow single extreme samples; BAU latency is heavy-tailed.
- **(a) QoE v2: Accept** the robust baseline (median and `(p84-p16)/2`) and a cap at the class absolute Critical (the
  relative part cannot pass it). **Reject** a separate winsorize step, because the robust quantiles already ignore
  the tail. Effect in the test: Critical max 502 ms → 65 / 80 ms.
- **(b) Graduated v1: Reject (no change).**

### Item 3: Fair-to-Critical gap

- **Finding.** Gap p50 0.5 ms in the test sample (0.9 ms Voice RX in the earlier report).
- **(a) QoE v2: Accept** the QoE v2 form: relative deviation gives Fair at most; Critical comes only from the
  absolute class limit. Gap p50 becomes 32 ms (Voice) and 47 ms (Transactional). G.107 supports it: absolute delay
  below 100 ms does not impair voice. **Reject** "3 sigma with a floored sigma": the gap stays at 2.2 to 2.4 ms.
- **(b) Graduated v1: Reject (no change).** The static gap is 40 ms (Voice, Video) and 30 ms (Transactional).

### Item 4: thresholds by traffic class

- **Finding.** The dynamic rule gives the same thresholds to all classes.
- **(a) QoE v2: Accept** class-specific absolute limits (G.114, Y.1541, RFC 4594 and the vendor defaults all
  separate the classes on absolute delay). **Reject** class-specific relative multipliers: no published source gives
  them, and a deviation from the path baseline is a property of the path. **Defer** the absolute values to F1: the
  test uses the vendor Critical (65 / 80 ms); the QoE v2 provisional knots are G.114-based (100 ms → 10 for Voice).
  At 3 levels, the vendor Fair (25 ms) does not work as an upper limit (section 4).
- **(b) Graduated v1: Reject (no change).** The static thresholds are already class-specific.

### Item 5: `any()` in the WIP path metrics

- **Finding.** `SDWAN/WIP/QoE_PATH_RAW_METRICS` (`41000009`) uses
  `any(if(metric = "<name>", value, float64_null()))` per label set and 5-minute bin. `any()` can pick the null of
  another metric's row, and `filter not is_null(value)` then drops the row. In the incident window for the 11 edges
  the dataset keeps 74.66% of RX latency, 2.06% of TX latency, 4.22% of RX jitter and 5.65% of TX jitter series
  buckets. In the incident hours the WIP latency scores of `41000014` hold 33% to 62% of the raw primary-site latency
  samples (data test report, parity table). Two reads of the stored
  dataset gave the same counts, so the loss is fixed when the dataset is materialized; an ad hoc run of the same OPAL
  (dynamic-threshold finding) gave 56 and then 22,951 rows for one bucket. The loss columns use `sum()` and are exact.
- **(a) QoE v2: Accept** (no action). The v2 path feature uses explicit aggregates (p50, p95 and max of the samples
  in each bin).
- **(b) Graduated v1: Accept** `any_not_null()` in `SDWAN/QoE/Path_Metrics`. It is the smallest change: the graduated
  link pipeline already uses `any_not_null()`, and with about 1 sample per series per bin it equals an explicit
  aggregate. Apply it in a separate reviewed change after static graduation completes.
- **User-visible effect.** Only the Vendor Portal correlation route reads the path score. In the incident window, rows grow
  from 248,054 to 503,662 (TX latency ×49, jitter ×18 to ×24, RX latency ×1.34). The mean Voice score per metric moves
  by 0.07 or less; the mean over all path-score rows moves from 9.254 to 9.207 because more latency rows count (the
  loss rows do not change, because their columns use `sum()`). The rows become the same in every materialization.

## 6. Expected effect on the Vendor Portal QoE values

For graduation sign-off: the regional gauges, the Impaired Sites box, the grid and the tier counts read the link
scores. Items 1 to 5 do not change them. Item 5 (b) changes only the path-score rows that the correlation route
reads (section 5). Items 1 to 4 change QoE v2 outputs only; Vendor Portal shows them after QoE v2 replaces v1. In the test,
the QoE v2 form (`v2_crit_only`) moves the BAU mean Voice score from 9.780 to 9.867 and the BAU mean Transactional
score from 9.780 to 9.918.

## 7. Alignment with QoE v2

- The QoE v2 design (`docs/QOE_V2_SNOWFLAKE_DESIGN.md`, "Governed initial values") lists the non-zero floor, the tail
  cap, the Fair/Critical separation through absolute floors, the class-specific knots and the canonical path key as
  accepted for v2, and says "do not patch v1". This record agrees: (a) is Accept for items 1 to 4, and (b) is no
  change for items 1 to 4.
- The record adds no new score definition and no new constant. The sigma floor (2 ms, 10%), the relative gate
  (+10 ms and ×1.5), the robust sigma and the 2-tick sustain rule are QoE v2 governed proposals. The 25 / 65 and
  50 / 80 ms values are the v1 static reference, which QoE v2 imports read-only.
- Item 5 (b) is a bug fix inside the existing v1 path definition, not a new definition.
- The record adds evidence that QoE v2 can use: the current OPAL (G-001), the null-threshold Critical, the heavy BAU
  tail, the 0 ms samples, and the new-path signal in INC0010001.

## 8. Follow-ups (proposed)

| # | Follow-up | Owner (proposed) |
|---|---|---|
| F1 | Ratify the QoE v2 absolute latency values per class (vendor 25 / 65 / 50 / 80 ms or the G.114 / Y.1541-based provisional knots) in the governed parameter tables. | QoE Calculation Owner, network team |
| F2 | In the WIP deprecation plan, move the readers of the dynamic rule to the QoE v2 output, or give them a minimal fix: dashboards `SDWAN Path Metrics Dynamic Threshold` (`41000039`), `SDWAN Path Metrics` (`41000037`) and the dev replay dashboard (`41000042`); monitor `Team/Path Latency Critical Deviation` (`41000041`, no action rule). The owners decide (tenant writes outside Terraform are stop points). The smallest fix is item 1 (sigma floor, and no score for null thresholds): in the test it cuts BAU non-Good onsets from 101.8 to 39.6 per 100 path-days. If `41000014` stays until then, repoint its input to `SDWAN/QoE/Path_Metrics` before `41000009` is deprecated. Do not graduate the mean/stddev rule. | Platform Lead, with the dashboard and monitor owners |
| F3 | Confirm what a 0 ms path latency sample means (17.66% of samples; gap G-002). | Network team |
| F4 | Apply item 5 (b) (`any_not_null()`) to `SDWAN/QoE/Path_Metrics`. | Platform Lead |
| F5 | Add a CI check covering SD-WAN dynamic-threshold regression tests on pull requests. | Platform Lead |

## 9. Review

- QoE Calculation Owner review: **pending**. the engineering lead records it on the story.
- Changes after review go in a new revision of this record.

## 10. References

1. Almes, G., Kalidindi, S., Zekauskas, M., Morton, A. RFC 7679, *A One-Way Delay Metric for IP Performance
   Metrics (IPPM)*, STD 81, 2016. <https://www.rfc-editor.org/rfc/rfc7679>
2. Almes, G., Kalidindi, S., Zekauskas, M., Morton, A. RFC 7680, *A One-Way Loss Metric for IP Performance Metrics
   (IPPM)*, STD 82, 2016. <https://www.rfc-editor.org/rfc/rfc7680>
3. Morton, A., Ramachandran, G., Maguluri, G. RFC 6703, *Reporting IP Network Performance Metrics: Different Points
   of View*, 2012. <https://www.rfc-editor.org/rfc/rfc6703>
4. Morton, A., Claise, B. RFC 5481, *Packet Delay Variation Applicability Statement*, 2009.
   <https://www.rfc-editor.org/rfc/rfc5481>
5. Babiarz, J., Chan, K., Baker, F. RFC 4594, *Configuration Guidelines for DiffServ Service Classes*, 2006.
   <https://www.rfc-editor.org/rfc/rfc4594>
6. ITU-T Recommendation G.114 (05/2003), *One-way transmission time*. <https://www.itu.int/rec/T-REC-G.114-200305-I>
7. ITU-T Recommendation G.107 (06/2015), *The E-model: a computational model for use in transmission planning*.
   <https://www.itu.int/rec/T-REC-G.107-201506-I>
8. ITU-T Recommendation Y.1541 (12/2011), *Network performance objectives for IP-based services*.
   <https://www.itu.int/rec/T-REC-Y.1541-201112-I>
9. Arista Networks. *QoE Explained for the VeloCloud SD-WAN*, knowledge base article 475163.
   <https://www.arista.com/en/support/knowledge-base/475163-qoe-explained-for-the-velocloud-sd-wan>
10. Hampel, F. R. The influence curve and its role in robust estimation. *JASA* 69(346):383-393, 1974.
    doi:10.1080/01621459.1974.10482962
11. Rousseeuw, P. J., Croux, C. Alternatives to the median absolute deviation. *JASA* 88(424):1273-1283, 1993.
    doi:10.1080/01621459.1993.10476408
12. Leys, C., Ley, C., Klein, O., Bernard, P., Licata, L. Detecting outliers: Do not use standard deviation around the
    mean, use absolute deviation around the median. *J. Exp. Soc. Psychol.* 49(4):764-766, 2013.
    doi:10.1016/j.jesp.2013.03.013
13. Hyndman, R. J., Fan, Y. Sample quantiles in statistical packages. *The American Statistician* 50(4):361-365, 1996.
    doi:10.1080/00031305.1996.10473566
14. NIST/SEMATECH e-Handbook of Statistical Methods, sections 1.3.5.6 (Measures of Scale), 1.3.5.17 (Detection of
    Outliers), 6.3.2.3 (CUSUM Control Charts), 6.3.2.4 (EWMA Control Charts).
    <https://www.itl.nist.gov/div898/handbook/>
15. Page, E. S. Continuous inspection schemes. *Biometrika* 41(1/2):100-115, 1954. doi:10.1093/biomet/41.1-2.100
16. Roberts, S. W. Control chart tests based on geometric moving averages. *Technometrics* 1(3):239-250, 1959.
    doi:10.1080/00401706.1959.10489860
17. Lucas, J. M., Saccucci, M. S. Exponentially weighted moving average control schemes: properties and enhancements.
    *Technometrics* 32(1):1-12, 1990. doi:10.1080/00401706.1990.10484583
18. Siffer, A., Fouque, P.-A., Termier, A., Largouët, C. Anomaly detection in streams with extreme value theory.
    *KDD '17*, 1067-1075, 2017. doi:10.1145/3097983.3098144
19. Bolot, J.-C. End-to-end packet delay and loss behavior in the Internet. *SIGCOMM '93*, 289-298, 1993.
    doi:10.1145/166237.166265
20. Paxson, V. End-to-end Internet packet dynamics. *IEEE/ACM Transactions on Networking* 7(3):277-292, 1999.
    doi:10.1109/90.779192
21. Hernandez, J. A., Phillips, I. W. Weibull mixture model to characterise end-to-end Internet delay at coarse
    time-scales. *IEE Proceedings - Communications* 153(2):295, 2006. doi:10.1049/ip-com:20050335
