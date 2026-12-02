"""Pure-Python oracle and source contracts for the M2 HMM SQL (R__QOE_V2_86)."""

import math
import re
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MIGRATION = ROOT / "db/migrations/R__QOE_V2_86_hmm.sql"
FIXTURE = ROOT / "db/tests/qoe_v2/fixtures/F__QOE_V2_86_hmm.sql"
STATES = ("HEALTHY", "DEGRADED", "DOWN")

# Fixture edges EDGE-HMM-1 (tight BAU latency, links) and EDGE-HMM-WIDE (wide BAU latency, no links).
# BAU: 12 ticks each. INC data: 41 ticks from 21:20 to 00:40. The run grid is all 84 five-minute ticks in
# (21:15, 04:15]; grid ticks without series rows carry neutral evidence.
# The M1 fixture's SDWAN guard trips 23:25-23:35.
BAU_LATENCY_MS = {
    "EDGE-HMM-1": [30, 40, 50, 40, 30, 50, 40, 40, 50, 30, 100, 100],
    "EDGE-HMM-WIDE": [10, 20, 40, 80, 160, 40, 40, 20, 80, 40, 10, 160],
}
BAU_TICKS = 12
BAU_SILENT_LINK_TICKS = 1  # EDGE-HMM-1 only
INC_START = datetime(2026, 9, 15, 21, 20)
INC_TICKS = [INC_START + timedelta(minutes=5 * i) for i in range(41)]
RUN_TICKS = [INC_START + timedelta(minutes=5 * i) for i in range(84)]
GUARDED = {datetime(2026, 9, 15, 23, 25), datetime(2026, 9, 15, 23, 30), datetime(2026, 9, 15, 23, 35)}
DOWN_START = datetime(2026, 9, 15, 23, 50)
RECOVERY = datetime(2026, 9, 16, 0, 35)

PRIORS = {
    "A_D_H": 0.04, "A_D_D": 0.95, "A_D_N": 0.01, "A_N_H": 0.02, "A_N_D": 0.01, "A_N_N": 0.97,
    "PI_H": 0.99, "PI_D": 0.009, "PI_N": 0.001, "P_MISS_D_FLOOR": 0.05, "P_MISS_N": 0.98,
    "P_LINK_SILENT_D": 0.5, "D_LATENCY_RATIO": 2.0, "D_LATENCY_SCALE": 0.35, "LLR_CLIP_RATIO": 30.0,
    "LINK_SILENT_SHARE_MIN": 0.5, "P_DEGRADED_FLAG": 0.5, "P_DOWN_FLAG": 0.9, "LINK_P1": 0.5, "LINK_K": 2.0,
    "PRIOR_TICKS": 1000.0, "PRIOR_A_H_D": 0.001, "PRIOR_A_H_N": 0.0005,
}


def inc_latency(edge, tick):
    hm = tick.strftime("%H:%M")
    if edge == "EDGE-HMM-WIDE":
        return 400.0 if "22:30" <= hm <= "22:45" else 40.0
    if hm == "22:00":
        return 10.0  # a drop is not DEGRADED evidence
    if hm == "23:00":
        return 60.0
    if "23:15" <= hm <= "23:45":
        return 80.0
    if DOWN_START <= tick < RECOVERY:
        return None
    return 40.0


def inc_missed(edge, tick):
    return edge == "EDGE-HMM-1" and DOWN_START <= tick < RECOVERY


def inc_silent_links(tick):
    """EDGE-HMM-1 links down (silent and not up) out of two."""
    return 2 if tick.strftime("%H:%M") in ("23:05", "23:10") or DOWN_START <= tick < RECOVERY else 0


def percentile_cont(values, fraction):
    ordered = sorted(values)
    rank = 1 + fraction * (len(ordered) - 1)
    low, high = math.floor(rank), math.ceil(rank)
    return ordered[low - 1] + (rank - low) * (ordered[high - 1] - ordered[low - 1])


def m1_latency_reference(edge):
    """M1 BAU latency baseline: center = median ln(ms); scale = max(0.05, (p84 - p16) / 2)."""
    logs = [math.log(value) for value in BAU_LATENCY_MS[edge]]
    return percentile_cont(logs, 0.5), max(0.05, (percentile_cont(logs, 0.84) - percentile_cont(logs, 0.16)) / 2)


def bau_degraded_entries(edge):
    """Runs of >= 2 consecutive BAU ticks at or above 2x the center (inclusive, 1e-9 log tolerance as in SQL)."""
    center, _ = m1_latency_reference(edge)
    entries = run = 0
    for value in BAU_LATENCY_MS[edge]:
        run = run + 1 if math.log(value) - center >= math.log(PRIORS["D_LATENCY_RATIO"]) - 1e-9 else 0
        entries += run == 2
    return entries


def trained_parameters(edge):
    prior = PRIORS["PRIOR_TICKS"]
    a_h_d = (bau_degraded_entries(edge) + PRIORS["PRIOR_A_H_D"] * prior) / (BAU_TICKS + prior)
    a_h_n = (0 + PRIORS["PRIOR_A_H_N"] * prior) / (BAU_TICKS + prior)
    p_link_h = min(0.49, max(0.002, BAU_SILENT_LINK_TICKS / BAU_TICKS)) if edge == "EDGE-HMM-1" else None
    return {"A_H_D": a_h_d, "A_H_N": a_h_n, "A_H_H": 1 - a_h_d - a_h_n, "P_LINK_H": p_link_h, "HB_P0": 0.002}


def latency_llr(z, scale):
    """One-sided per-direction log LR DEGRADED vs HEALTHY on d = max(z, 0) * s.

    Both states use sigma = max(0.35, s): HEALTHY N(0, sigma), DEGRADED N(ln 2, sigma). The LLR is linear in d,
    crosses zero at sqrt(2) x the BAU center on every edge, and a drop counts exactly like the center.
    """
    sigma = max(PRIORS["D_LATENCY_SCALE"], scale)
    d = max(z, 0.0) * scale
    mu = math.log(PRIORS["D_LATENCY_RATIO"])
    return (mu * d - 0.5 * mu**2) / sigma**2


def tick_log_ratios(edge, tick, params):
    """Return (log LR DEGRADED, log LR DOWN) vs HEALTHY after flooring each state at -ln(clip) below the best."""
    if tick in GUARDED or tick not in INC_TICKS:
        raw_d = raw_n = 0.0
    else:
        center, scale = m1_latency_reference(edge)
        raw_d = 0.0
        latency = inc_latency(edge, tick)
        if latency is not None:
            raw_d += 2 * latency_llr((math.log(latency) - center) / scale, scale)  # RX and TX
        p0 = params["HB_P0"]
        p_d = max(p0, PRIORS["P_MISS_D_FLOOR"])
        missed = inc_missed(edge, tick)
        raw_d += math.log(p_d / p0) if missed else math.log((1 - p_d) / (1 - p0))
        raw_n = math.log(PRIORS["P_MISS_N"] / p0) if missed else math.log((1 - PRIORS["P_MISS_N"]) / (1 - p0))
        p_link = params["P_LINK_H"]
        if not missed and p_link is not None:
            if inc_silent_links(tick) / 2 >= PRIORS["LINK_SILENT_SHARE_MIN"]:
                raw_d += math.log(PRIORS["P_LINK_SILENT_D"] / p_link)
            else:
                raw_d += math.log((1 - PRIORS["P_LINK_SILENT_D"]) / (1 - p_link))
    best = max(0.0, raw_d, raw_n)
    floor = -math.log(PRIORS["LLR_CLIP_RATIO"])
    healthy = max(floor, -best)
    return max(floor, raw_d - best) - healthy, max(floor, raw_n - best) - healthy


def hmm_oracle(edge="EDGE-HMM-1"):
    """Scaled forward filter, log-space Viterbi and filtered flags, mirroring QOE_V2_RUN_HMM."""
    params = trained_parameters(edge)
    a = [
        [params["A_H_H"], params["A_H_D"], params["A_H_N"]],
        [PRIORS["A_D_H"], PRIORS["A_D_D"], PRIORS["A_D_N"]],
        [PRIORS["A_N_H"], PRIORS["A_N_D"], PRIORS["A_N_N"]],
    ]
    initial = [PRIORS["PI_H"], PRIORS["PI_D"], PRIORS["PI_N"]]
    alpha = delta = None
    rows, backpointers = [], []
    for tick in RUN_TICKS:
        llr_d, llr_n = tick_log_ratios(edge, tick, params)
        log_e = [0.0, llr_d, llr_n]
        if alpha is None:
            predicted = initial
            base = [math.log(value) for value in initial]
            psi = [None, None, None]
        else:
            predicted = [sum(alpha[i] * a[i][j] for i in range(3)) for j in range(3)]
            base, psi = [], []
            for j in range(3):
                candidates = [delta[i] + math.log(a[i][j]) for i in range(3)]
                best = max(range(3), key=lambda i: candidates[i])
                base.append(candidates[best])
                psi.append(best)
        weighted = [predicted[j] * math.exp(log_e[j]) for j in range(3)]
        denominator = sum(weighted)
        alpha = [value / denominator for value in weighted]
        delta = [base[j] + log_e[j] for j in range(3)]
        backpointers.append(psi)
        if alpha[2] >= PRIORS["P_DOWN_FLAG"]:
            flag = "DOWN"
        elif alpha[1] + alpha[2] >= PRIORS["P_DEGRADED_FLAG"]:
            flag = "DEGRADED"
        else:
            flag = "HEALTHY"
        rows.append({"tick": tick, "p": alpha, "filtered": flag, "loglik": math.log(denominator)})
    state = max(range(3), key=lambda j: delta[j])
    path = [state]
    for psi in reversed(backpointers[1:]):
        state = psi[state]
        path.append(state)
    for row, state in zip(rows, reversed(path)):
        row["viterbi"] = STATES[state]
    return rows


def link_cusum_oracle():
    p0 = trained_parameters("EDGE-HMM-1")["P_LINK_H"]
    p1 = PRIORS["LINK_P1"]
    threshold = (PRIORS["LINK_K"] - 0.5) * math.log(p1 / p0)
    cumulative = floor = 0.0
    rows = []
    for tick in INC_TICKS:
        if tick in GUARDED or inc_missed("EDGE-HMM-1", tick):
            continue
        down = inc_silent_links(tick) / 2 >= PRIORS["LINK_SILENT_SHARE_MIN"]
        cumulative += math.log(p1 / p0) if down else math.log((1 - p1) / (1 - p0))
        floor = min(floor, cumulative)
        rows.append((tick, cumulative - floor, threshold))
    return rows


def _at(rows, hm):
    return next(row for row in rows if row["tick"].strftime("%H:%M") == hm)


def _first(rows, predicate):
    return next(row["tick"].strftime("%H:%M") for row in rows if predicate(row))


def _fixture_float(name):
    match = re.search(rf"'{name}',([-0-9.e]+)\)", FIXTURE.read_text())
    assert match, name
    return float(match.group(1))


def test_trained_parameters_combine_bau_counts_with_council_priors():
    params = trained_parameters("EDGE-HMM-1")
    assert params["A_H_D"] == 2 / 1012
    assert params["A_H_N"] == 0.5 / 1012
    assert params["P_LINK_H"] == 1 / 12
    center, scale = m1_latency_reference("EDGE-HMM-1")
    assert center == math.log(40)
    assert math.log(100) - center >= math.log(2) > math.log(50) - center
    assert m1_latency_reference("EDGE-HMM-WIDE")[1] > PRIORS["D_LATENCY_SCALE"] > scale
    # EDGE-HMM-1: 12:50/12:55 at 2.5x. EDGE-HMM-WIDE: 12:15/12:20 at exactly 2x and 4x (inclusive despite log rounding).
    assert math.log(80) - math.log(40) < math.log(2)
    assert bau_degraded_entries("EDGE-HMM-1") == bau_degraded_entries("EDGE-HMM-WIDE") == 1
    assert trained_parameters("EDGE-HMM-WIDE")["A_H_D"] == 2 / 1012


def test_latency_evidence_is_one_sided_and_monotone():
    for scale in (0.05, 0.2, 0.35, 0.7, 1.5):
        assert latency_llr(-3.0, scale) == latency_llr(0.0, scale) < 0
        rises = [latency_llr(math.log(ratio) / scale, scale) for ratio in (1.1, 1.5, 2.0, 4.0, 10.0)]
        assert rises == sorted(rises)
    assert latency_llr(math.log(1.22) / 0.05, 0.05) < 0  # tight edges do not flag at ~1.2x
    for scale in (0.05, 0.7):
        assert math.isclose(latency_llr(math.log(math.sqrt(2)) / scale, scale), 0.0, abs_tol=1e-12)
    assert latency_llr(math.log(10) / 0.7, 0.7) > 0  # wide edges favour DEGRADED at 10x


def test_forward_filter_is_normalized_and_flags_match_council_dwell():
    rows = hmm_oracle()
    assert all(math.isclose(sum(row["p"]), 1.0, abs_tol=1e-12) for row in rows)
    assert _at(rows, "22:00")["filtered"] == "HEALTHY"  # latency drop
    # One 2x tick does not cross p(D or DOWN) >= 0.5; the second does (B9 two-tick rule).
    assert _at(rows, "23:15")["filtered"] == "HEALTHY"
    assert _first(rows, lambda row: row["filtered"] != "HEALTHY") == "23:20"
    assert _at(rows, "23:10")["filtered"] == "HEALTHY"  # link silence alone, with normal latency
    assert _first(rows, lambda row: row["filtered"] == "DOWN") == "00:00"
    assert _at(rows, "00:40")["filtered"] == "HEALTHY"


def test_wide_edge_ten_times_spike_is_degraded():
    rows = hmm_oracle("EDGE-HMM-WIDE")
    assert _first(rows, lambda row: row["filtered"] != "HEALTHY") == "22:35"
    assert all(row["filtered"] == "HEALTHY" for row in rows if row["tick"].strftime("%H:%M") < "22:30")


def test_viterbi_backtrack_places_onsets_and_recovery():
    rows = hmm_oracle()
    assert _first(rows, lambda row: row["viterbi"] == "DEGRADED") == "23:15"
    assert _first(rows, lambda row: row["viterbi"] == "DOWN") == "23:50"
    assert _first(rows, lambda row: row["tick"] >= RECOVERY and row["viterbi"] == "HEALTHY") == "00:35"
    assert all(row["viterbi"] == "DOWN" for row in rows if DOWN_START <= row["tick"] < RECOVERY)


def test_link_cusum_alarms_on_second_consecutive_down_tick():
    rows = link_cusum_oracle()
    first_alarm = next(tick for tick, stat, threshold in rows if stat > threshold)
    assert first_alarm.strftime("%H:%M") == "23:10"
    stat_2310 = next(stat for tick, stat, _ in rows if tick.strftime("%H:%M") == "23:10")
    assert math.isclose(stat_2310, 2 * math.log(6), abs_tol=1e-12)


def test_fixture_expected_values_match_oracle():
    rows = hmm_oracle()
    for hm, label in (("23:15", "2315"), ("23:20", "2320"), ("23:50", "2350"), ("00:00", "0000"), ("00:35", "0035")):
        row = _at(rows, hm)
        assert math.isclose(_fixture_float(f"P_DEGRADED_{label}"), row["p"][1], abs_tol=1e-15)
        assert math.isclose(_fixture_float(f"P_DOWN_{label}"), row["p"][2], abs_tol=1e-15)
    assert math.isclose(_fixture_float("LOGLIK_2320"), _at(rows, "23:20")["loglik"], abs_tol=1e-15)
    assert math.isclose(_fixture_float("P_DEGRADED_2200"), _at(rows, "22:00")["p"][1], abs_tol=1e-15)
    wide = hmm_oracle("EDGE-HMM-WIDE")
    assert math.isclose(_fixture_float("WIDE_P_DEGRADED_2245"), _at(wide, "22:45")["p"][1], abs_tol=1e-15)
    fixture = FIXTURE.read_text()
    for expected in ("2026-09-15 23:20:00", "2026-09-16 00:00:00", "2026-09-15 23:15:00", "2026-09-15 23:50:00",
                     "2026-09-16 00:35:00", "2026-09-15 23:10:00", "2026-09-15 22:35:00"):
        assert expected in fixture


def test_hmm_sql_contracts():
    sql = re.sub(r"\s+", " ", MIGRATION.read_text()).upper()
    train = sql.split("CREATE OR REPLACE PROCEDURE QOE_V2_TRAIN_HMM", 1)[1].split("CREATE OR REPLACE PROCEDURE", 1)[0]
    apply = sql.split("CREATE OR REPLACE PROCEDURE QOE_V2_RUN_HMM", 1)[1]
    assert "MERGE" not in sql and "UPDATE " not in sql and "WITH RECURSIVE" not in sql
    assert "ARRAY_CONSTRUCT_KEEP_NULL" not in sql
    for expected in ("DECLARE -- DECLARED BEFORE BEGIN", "WHERE NOT EXISTS (SELECT 1 FROM QOE_V2_MODEL_TRAINING",
                     "'DUPLICATE_TRAINING'", "'BAU_RUN_CONTEXT_REQUIRED'", "'M1_TRAINING_REQUIRED'",
                     "QOE_FEAT_SDWAN_LINK_5M", "'PROVISIONAL'", "TRAINING_CALL_ID=:V_TRAINING_CALL_ID",
                     "F.LINK_SILENT OR NOT F.LINK_UP", "LEAST(0.49::FLOAT,GREATEST(0.002::FLOAT,",
                     "-0.000000001", "'BAU_DAYS_OVERLAP'", "'BAU_DAY_MISSING'", "FOR D IN 1 TO 7 DO",
                     "INSERT INTO QOE_V2_MODEL_TRAINING_RUN", "DELETE FROM QOE_V2_MODEL_TRAINING_SAMPLE"):
        assert expected in train
    assert train.startswith("(P_BAU_RUN_KEYS ARRAY, P_MODEL_PARAMETER_VERSION VARCHAR)")
    first_statement = apply.split("BEGIN", 1)[1].strip()
    assert first_statement.startswith("-- DECISION 116")
    assert "DELETE FROM QOE_V2_MODEL_HMM_STATE" in first_statement[:200]
    for expected in ("FOR I IN 1 TO V_TICK_COUNT DO", "FOR J IN 1 TO V_BACK_STEPS DO",
                     "IF (V_REPLAY_MODE='AS_OF_EVENT')", "'LINK_AVAILABILITY'", "'HMM_TRAINING_INCOMPLETE'",
                     "'MODEL_SERIES_MISSING'", "'WINDOW_TOO_LONG'",
                     "GREATEST(S.Z_VALUE,0)*S.REF_SCALE-0.5*POWER(LN(GP.D_LATENCY_RATIO),2))",
                     "POWER(GREATEST(GP.D_LATENCY_SCALE,S.REF_SCALE),2)", "'GUARD_STATE_UNKNOWN'",
                     "METRIC='HEARTBEAT' AND RAW_VALUE=0", "TABLE(GENERATOR(ROWCOUNT=>96))",
                     "DATEDIFF(MINUTE,V_WINDOW_START_UTC,V_WINDOW_END_UTC)/5",
                     "MAX(IFF(OBS_STATUS='OBSERVED',REF_CENTER,NULL)) AS HB_P0",
                     "DELETE FROM QOE_V2_MODEL_HMM_EVIDENCE"):
        assert expected in apply
    assert "QOE_V2_QUALITY_STATE" not in apply and "QOE_V2_AVAILABILITY" not in apply
    assert "COUNT(DISTINCT TICK_END_UTC)" not in apply  # the tick grid comes from the run bounds
    blocked_retry = FIXTURE.read_text().split("LET V_LEFTOVER NUMBER", 1)[1].split(";", 1)[0]
    for table in ("HMM_STATE", "HMM_WORK", "HMM_PATH", "HMM_EVIDENCE"):
        assert f"QOE_V2_MODEL_{table} WHERE RUN_KEY='M1_INC_RUN'" in blocked_retry


def test_hmm_edge_quality_is_optional():
    sql = re.sub(r"\s+", " ", MIGRATION.read_text())
    assert "V_PINNED_PAIRS<>21 OR V_PINNED_ROWS<>21 OR V_EDGE_QUALITY_DAYS NOT IN (0,7)" in sql
    assert "IN ('QOE_FEAT_SDWAN_EDGE_QUALITY_5M'," not in sql
    assert sql.count("'diagnostic_code',IFF(") == 3
    assert "COALESCE(O.LAT_LLR,0)" in sql
