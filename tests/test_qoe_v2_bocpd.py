"""Pure-Python oracle and source contracts for the M3 BOCPD SQL (R__QOE_V2_87, decisions 129/131)."""

import math
import random
import re
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MIGRATION = ROOT / "db/migrations/R__QOE_V2_87_bocpd.sql"
FIXTURE = ROOT / "db/tests/qoe_v2/fixtures/F__QOE_V2_87_bocpd.sql"
HAZARD = 1 / 288
R_MAX = 96
SCORE_RUN_LENGTH = 5
PRIOR = (0, 0.0, 1.0, 1.0)  # N_OBS, MU, KAPPA, BETA; ALPHA = 1 + N_OBS / 2
THRESHOLDS = (
    [(50 + i) / 100 for i in range(50)]
    + [(991 + i) / 1000 for i in range(9)]
    + [(9991 + i) / 10000 for i in range(9)]
)

# Fixture world (F__QOE_V2_87): one edge and one site; BAU days at ticks 1-12 and 150-157, incident at ticks 1-12.
BAU_START = datetime(2026, 9, 8, 21, 10)
INC_START = datetime(2026, 9, 15, 21, 15)
BAU_TICKS = list(range(1, 13)) + list(range(150, 158))
# SDWAN guard trips on BAU day 1's last tick and clears on day 2 tick 3, so day 2 ticks 1-2 are GUARDED.
EDGE_GUARDED = {(2, 1), (2, 2)}
INC_TICKS = list(range(1, 13))
SQL_FORMULAS = (
    "IFF(T.DAY=3 AND T.K BETWEEN 152 AND 155,160,IFF(T.DAY=6 AND T.K BETWEEN 5 AND 7,110,40+4*MOD(13*T.DAY+7*T.K,6)))",
    "IFF(T.K>=6,160,40+4*MOD(7*T.K,6))",
    "IFF(T.DAY=5 AND T.K BETWEEN 4 AND 6,4,IFF(T.DAY=2 AND T.K BETWEEN 154 AND 155,7,10+MOD(T.DAY+T.K,3)))",
    "IFF(T.K BETWEEN 8 AND 10,3,10+MOD(T.K,3))",
)


def bau_latency(day, k):
    if day == 3 and 152 <= k <= 155:
        return 160
    if day == 6 and 5 <= k <= 7:
        return 110
    return 40 + 4 * ((13 * day + 7 * k) % 6)


def inc_latency(k):
    return 160 if k >= 6 else 40 + 4 * ((7 * k) % 6)


def bau_ap(day, k):
    if day == 5 and 4 <= k <= 6:
        return 4
    if day == 2 and 154 <= k <= 155:
        return 7
    return 10 + (day + k) % 3


def inc_ap(k):
    return 3 if 8 <= k <= 10 else 10 + k % 3


def bau_tick(day, k):
    return BAU_START + timedelta(days=day - 1, minutes=5 * k)


def edge_ticks(day):
    return [k for k in BAU_TICKS if (day, k) not in EDGE_GUARDED]


def percentile_cont(values, fraction):
    ordered = sorted(values)
    rank = 1 + fraction * (len(ordered) - 1)
    low, high = math.floor(rank), math.ceil(rank)
    return ordered[low - 1] + (rank - low) * (ordered[high - 1] - ordered[low - 1])


def m1_references():
    """M1 BAU references: latency per UTC hour (median ln ms, max(0.05, (p84-p16)/2)); Wireless AP median/p10/p90."""
    by_hour = {}
    for day in range(1, 8):
        for k in edge_ticks(day):
            by_hour.setdefault(bau_tick(day, k).hour, []).append(math.log(bau_latency(day, k)))
    latency = {hour: (percentile_cont(v, 0.5), max(0.05, (percentile_cont(v, 0.84) - percentile_cont(v, 0.16)) / 2))
               for hour, v in by_hour.items()}
    counts = [bau_ap(day, k) for day in range(1, 8) for k in BAU_TICKS]
    median = percentile_cont(counts, 0.5)
    ap_scale = max(0.05, (percentile_cont(counts, 0.9) - percentile_cont(counts, 0.1)) / (2.563 * median))
    return latency, median, ap_scale


LATENCY_REF, AP_MEDIAN, AP_SCALE = m1_references()


def latency_z(tick, latency_ms):
    center, scale = LATENCY_REF[tick.hour]
    return max((math.log(latency_ms) - center) / scale, 0.0)  # better than BAU counts as the center (decision 131)


def ap_z(count):
    return max((1 - count / AP_MEDIAN) / AP_SCALE, 0.0)


def _lse(values):
    top = max(values)
    return top + math.log(sum(math.exp(v - top) for v in values))


def _log_pred(z, n, mu, kappa, beta):
    alpha, nu = 1 + n / 2, 2 + n
    scale2 = beta * (kappa + 1) / (alpha * kappa)
    return (math.lgamma((nu + 1) / 2) - math.lgamma(nu / 2) - 0.5 * math.log(nu * math.pi * scale2)
            - (nu + 1) / 2 * math.log(1 + (z - mu) ** 2 / (nu * scale2)))


def _update(n, mu, kappa, beta, z):
    return n + 1, (kappa * mu + z) / (kappa + 1), kappa + 1, beta + kappa * (z - mu) ** 2 / (2 * (kappa + 1))


def initial_state():
    return {R_MAX: (0.0, PRIOR)}


def step(state, z, hazard=HAZARD):
    """One 5-minute tick; z None = no observation (hazard only). Run lengths >= R_MAX keep long-run stats."""
    preds = {r: lp + (0.0 if z is None else _log_pred(z, *stats)) for r, (lp, stats) in state.items()}
    grown = {0: [(_lse(list(preds.values())) + math.log(hazard), PRIOR, -1)]}
    for r, (_, stats) in state.items():
        grown.setdefault(min(r + 1, R_MAX), []).append(
            (preds[r] + math.log1p(-hazard), stats if z is None else _update(*stats, z), r))
    merged = {r: (_lse([i[0] for i in items]), max(items, key=lambda i: i[2])[1]) for r, items in grown.items()}
    norm = _lse([lp for lp, _ in merged.values()])
    return {r: (lp - norm, stats) for r, (lp, stats) in merged.items()}


def gap(state, ticks):
    """Closed form of `ticks` steps without an observation, as in the SQL filter."""
    out = {r: (math.log(HAZARD) + r * math.log1p(-HAZARD), PRIOR) for r in range(min(ticks, R_MAX))}
    long_run = [lp + ticks * math.log1p(-HAZARD) for r, (lp, _) in state.items() if r + ticks >= R_MAX]
    if ticks > R_MAX:
        long_run.append(math.log((1 - HAZARD) ** R_MAX - (1 - HAZARD) ** ticks))
    for r, (lp, stats) in state.items():
        if r + ticks < R_MAX:
            out[r + ticks] = (lp + ticks * math.log1p(-HAZARD), stats)
    out[R_MAX] = (_lse(long_run), state[R_MAX][1])
    return out


def score(state):
    return sum(math.exp(lp) for r, (lp, _) in state.items() if r <= SCORE_RUN_LENGTH)


def run_filter(z_by_tick, n_ticks, hazard=HAZARD):
    """Score and MAP run length at each observed tick of one series over a run of n_ticks."""
    state, out = initial_state(), {}
    for k in range(1, n_ticks + 1):
        state = step(state, z_by_tick.get(k), hazard)
        if k in z_by_tick:
            out[k] = (score(state), max(state, key=lambda r: state[r][0]))
    return out


def bau_day(day, hazard=HAZARD):
    latency = run_filter({k: latency_z(bau_tick(day, k), bau_latency(day, k)) for k in edge_ticks(day)}, 288, hazard)
    flat = run_filter({k: 0.0 for k in edge_ticks(day)}, 288, hazard)  # JITTER and LOSS_PKTS: constant, z = 0
    site = run_filter({k: ap_z(bau_ap(day, k)) for k in BAU_TICKS}, 288, hazard)
    return latency, flat, site


def onsets(seq, threshold):
    """Decision 150: an alarm needs two consecutive scored ticks >= threshold; an onset starts such a run."""
    return sum(1 for i in range(1, len(seq)) if seq[i] >= threshold and seq[i - 1] >= threshold
               and (i < 2 or seq[i - 2] < threshold))


def family_scores(day, hazard=HAZARD):
    latency, flat, site = bau_day(day, hazard)
    return {("EDGE", "LATENCY"): [latency[k][0] for k in edge_ticks(day)],
            ("EDGE", "JITTER"): [flat[k][0] for k in edge_ticks(day)],
            ("SITE", "WIRELESS_AP_DROP"): [site[k][0] for k in BAU_TICKS]}


def calibrate():
    """Per grain and metric family: smallest grid threshold with at most one onset per entity per BAU week."""
    days = [family_scores(day) for day in range(1, 8)]
    chosen = {}
    for family in days[0]:
        per_day = [d[family] for d in days]
        chosen[family] = next(t for t in THRESHOLDS if sum(onsets(seq, t) for seq in per_day) <= 1)
        margin = min(abs(s - t) for seq in per_day for s in seq for t in THRESHOLDS)
        assert margin > 1e-6, family  # no score sits on a grid value, so SQL float noise cannot flip an onset
    return chosen


def _fixture_float(name):
    match = re.search(rf"'{name}',([-0-9.e]+)\)", FIXTURE.read_text())
    assert match, name
    return float(match.group(1))


def test_closed_form_gap_equals_tick_by_tick_steps():
    rng = random.Random(7)
    observed = sorted(rng.sample(range(1, 400), 60))
    values = {i: max(0.0, rng.gauss(0, 1)) + (3.0 if i > 200 else 0.0) for i in observed}
    stepped, lazy, last = initial_state(), initial_state(), 0
    for tick in range(1, 401):
        stepped = step(stepped, values.get(tick))
        if tick in values:
            lazy = step(gap(lazy, tick - last - 1), values[tick])
            last = tick
            assert math.isclose(score(stepped), score(lazy), abs_tol=1e-12)


def test_student_t_constant_recursion_matches_lgamma():
    for n in range(0, 300):
        nu = 2 + n
        base = -0.12078223763524522 if n % 2 == 0 else 0.12078223763524522
        recursion = base + sum(math.log((k + 1) / k) for k in range(2 + n % 2, n + 1, 2))
        assert math.isclose(recursion, math.lgamma((nu + 1) / 2) - math.lgamma(nu / 2), abs_tol=1e-10)


def test_fixture_oracle_values_and_thresholds():
    fixture = FIXTURE.read_text()
    for formula in SQL_FORMULAS:
        assert formula in fixture
    assert BAU_TICKS[12] - BAU_TICKS[11] - 1 > R_MAX  # the BAU gap exercises the long-run row and the (1-H)^R terms
    latency3 = bau_day(3)[0]
    inc_latency_rows = run_filter(
        {k: latency_z(INC_START + timedelta(minutes=5 * k), inc_latency(k)) for k in INC_TICKS}, 84
    )
    inc_site_rows = run_filter({k: ap_z(inc_ap(k)) for k in INC_TICKS}, 84)
    expected = {
        "BAU_D3_CP_0940": latency3[150][0],
        "BAU_D3_CP_1005": latency3[155][0],
        "BAU_D3_CP_1015": latency3[157][0],
        "INC_LAT_CP_2145": inc_latency_rows[6][0],
        "INC_LAT_CP_2200": inc_latency_rows[9][0],
        "INC_LAT_CP_2215": inc_latency_rows[12][0],
        "INC_AP_CP_2155": inc_site_rows[8][0],
    }
    for name, value in expected.items():
        assert math.isclose(_fixture_float(name), value, abs_tol=1e-15), name
    assert f"IFF(NOT EQUAL_NULL(V_MAP_1005,{latency3[155][1]})" in fixture
    hour21 = [k for day in range(1, 8) for k in edge_ticks(day) if bau_tick(day, k).hour == 21]
    assert len(hour21) == 61 and "NOT EQUAL_NULL(V_HOUR21_SAMPLES,61)" in fixture
    bau_state_rows = sum(4 * len(edge_ticks(day)) + len(BAU_TICKS) for day in range(1, 8))  # LOSS_PKTS not scored
    assert bau_state_rows == 692 and "V_BAU_STATE_ROWS<>692" in fixture and "V_STATE_ROWS<>60" in fixture
    assert calibrate() == {("EDGE", "LATENCY"): 0.5, ("EDGE", "JITTER"): 0.5, ("SITE", "WIRELESS_AP_DROP"): 0.5}
    days = [family_scores(day) for day in range(1, 8)]
    rates = {f: sum(onsets(d[f], 0.5) for d in days) for f in days[0]}
    assert rates == {("EDGE", "LATENCY"): 1, ("EDGE", "JITTER"): 0, ("SITE", "WIRELESS_AP_DROP"): 1}
    for expected in ("('EDGE','LATENCY','THRESHOLD',0.5),('EDGE','LATENCY','BAU_ALARM_RATE',1)",
                     "('EDGE','JITTER','THRESHOLD',0.5),('EDGE','JITTER','BAU_ALARM_RATE',0)",
                     "('SITE','WIRELESS_AP_DROP','THRESHOLD',0.5),('SITE','WIRELESS_AP_DROP','BAU_ALARM_RATE',1)"):
        assert expected in fixture, expected


def test_bocpd_sql_contracts():
    text = MIGRATION.read_text()
    sql = re.sub(r"\s+", " ", text).upper()
    assert (
        "MERGE" not in sql
        and "UPDATE " not in sql
        and "WITH RECURSIVE" not in sql
        and "ARRAY_CONSTRUCT_KEEP_NULL" not in sql
    )
    for step_name in (
        "QOE_V2_TRAIN_MODELS(",
        "QOE_V2_TRAIN_BOCPD_DAY(",
        "QOE_V2_CALIBRATE_BOCPD(",
        "QOE_V2_RUN_BOCPD(",
    ):
        assert step_name in text.split("CREATE TABLE", 1)[0]  # documented call sequence
    day = (
        sql.split("CREATE OR REPLACE PROCEDURE QOE_V2_TRAIN_BOCPD_DAY", 1)[1]
        .split("CREATE OR REPLACE PROCEDURE", 1)[0]
    )
    for expected in (
        "'BAU_RUN_CONTEXT_REQUIRED'",
        "'M1_TRAINING_REQUIRED'",
        "'BOCPD_CHUNK_INVALID'",
        "CALL QOE_V2_RUN_MODELS(",
        "('HAZARD',0.003472222222222222)",
        "('R_MAX',96.0)",
        "('SCORE_RUN_LENGTH',5.0)",
    ):
        assert expected in day, expected
    assert float("0.003472222222222222") == HAZARD  # the literal is exactly the double 1/288
    calibrate_sql = (
        sql.split("CREATE OR REPLACE PROCEDURE QOE_V2_CALIBRATE_BOCPD", 1)[1]
        .split("CREATE OR REPLACE PROCEDURE", 1)[0]
    )
    for expected in ("'BAU_RUN_CONTEXT_REQUIRED'", "'BAU_DAYS_OVERLAP'", "'BAU_DAY_MISSING'", "'BOCPD_DAY_INCOMPLETE'",
                     "ORDER BY IFF(RATE<=1,0,1),IFF(RATE<=1,0,RATE),HAZARD DESC,THRESHOLD",
                     "P.RECORDED_ROWS=COALESCE(S.STATE_ROWS,0)"):
        assert expected in calibrate_sql, expected
    code = re.sub(r"\s+", " ", re.sub(r"--[^\n]*", "", text)).upper()
    for procedure in ("QOE_V2_BOCPD_FILTER", "QOE_V2_RUN_BOCPD"):  # decision 116: delete first
        body = code.split(f"CREATE OR REPLACE PROCEDURE {procedure}", 1)[1].split("BEGIN", 1)[1].strip()
        assert body.startswith("DELETE FROM QOE_V2_MODEL_BOCPD_STATE"), procedure
    filter_sql = (
        sql.split("CREATE OR REPLACE PROCEDURE QOE_V2_BOCPD_FILTER", 1)[1]
        .split("CREATE OR REPLACE PROCEDURE", 1)[0]
    )
    assert (
        "GREATEST(S.Z_VALUE,0)" in filter_sql
        and "S.OBS_STATUS='OBSERVED'" in filter_sql
        and "'WINDOW_TOO_LONG'" in filter_sql
    )
    assert "'HEARTBEAT'" not in filter_sql  # heartbeat and link use Bernoulli CUSUM (decision 129)
    apply_sql = sql.split("CREATE OR REPLACE PROCEDURE QOE_V2_RUN_BOCPD", 1)[1]
    assert "IF (V_RUN_TICKS>96)" in apply_sql and "'WINDOW_TOO_LONG'" in apply_sql


def test_guard_state_continues_from_previous_bau_day():
    for name, readers in (("R__QOE_V2_85_model_series.sql", 2), ("R__QOE_V2_86_hmm.sql", 1)):
        sql = re.sub(r"\s+", " ", (ROOT / "db/migrations" / name).read_text()).upper()
        # each guard reader unions this run's pin with the previous BAU day's pin, read through that day's binding
        prev_guard_join = (
            "FROM IDENTIFIER(:V_PREV_GUARD_TABLE) G "
            "JOIN QOE_V2_RUN_FEATURE_SOURCE GM ON GM.RUN_KEY=:V_PREV_DAY_RUN_KEY"
        )
        curr_guard_join = "FROM IDENTIFIER(:V_GUARD_TABLE) G JOIN QOE_V2_RUN_FEATURE_SOURCE GM ON GM.RUN_KEY"
        assert sql.count(prev_guard_join) == readers, name
        assert sql.count(curr_guard_join) == readers, name
        assert "IFF(V_PREV_DAY_RUN_KEY IS NULL,V_DAY_START_UTC,DATEADD(DAY,-1,V_DAY_START_UTC))" in sql, name
        pin_rank = "ORDER BY P.PIN_PRIORITY) AS PIN_RANK FROM GUARD_PINNED P) WHERE PIN_RANK=1"
        assert sql.count(pin_rank) == readers, name  # this run's pin wins
    fixture = FIXTURE.read_text()
    assert "IFF(NOT EQUAL_NULL(V_DAY3_FIRST_OBSERVED,1),'BOCPD_LEAD_IN_PIN_PRIORITY_LOST'" in fixture
    assert (
        "'QOE_V2_FX_BOCPD_GUARD','" in fixture
        and "'2026-09-09 21:10:00')," in fixture
        and "QOE_V2_FX_BOCPD_GUARD_B" in fixture
    )


def test_bocpd_calibration_skips_grains_without_bau_series():
    sql = re.sub(r"\s+", " ", MIGRATION.read_text())
    assert "SELECT ENTITY_GRAIN,METRIC,COUNT(DISTINCT ENTITY_ID) AS N_ENTITIES FROM ENTITY_TICK" in sql
    assert "IF (V_FAMILIES=0 OR V_ALARM_ROWS<>5*V_FAMILIES OR V_PARAM_CALLS<>1) THEN" in sql
    assert sql.count("'diagnostic_code',IFF(") == 3
    fixture = FIXTURE.read_text()
    assert "CREATE OR REPLACE PROCEDURE QOE_V2_TEST_MODEL_BOCPD_NOEQ()" in fixture
    assert calibrate()[("SITE", "WIRELESS_AP_DROP")] == 0.5


def test_hazard_calibration_fixture_oracles():
    candidate = 1 / 1440
    scores = family_scores(3, candidate)
    prior = family_scores(3)
    latency = next(t for t in THRESHOLDS if onsets(scores[("EDGE", "LATENCY")], t) + (0.75 >= t) <= 1)
    jitter = next(t for t in THRESHOLDS if onsets(prior[("EDGE", "JITTER")], t) <= 1)
    site = next(t for t in THRESHOLDS if onsets(prior[("SITE", "WIRELESS_AP_DROP")], t) + (0.6 >= t) + (0.62 >= t) <= 1)
    assert (latency, jitter, site) == (0.73, 0.5, 0.61)
    assert onsets(prior[("EDGE", "JITTER")], 0.5) == 0
    assert onsets([0.99995, 0.99995, 0.1, 0.99995, 0.99995], 0.9999) == 2  # recorded prior-hazard EDGE day: two onsets
    # Decision 151: two two-tick runs at 0.99985 on each of the seven days select the new grid's top value, uncapped.
    top_day = [0.99985, 0.99985, 0.1, 0.99985, 0.99985]
    assert next(t for t in THRESHOLDS if 7 * onsets(top_day, t) <= 1) == 0.9999 and onsets(top_day, 0.9999) == 0
    assert 7 * onsets(top_day, 0.9998) == 14
    inc_z = {k: latency_z(INC_START + timedelta(minutes=5 * k), inc_latency(k)) for k in INC_TICKS}
    inc = run_filter(inc_z, 84, candidate)
    assert math.isclose(_fixture_float("BAU_D3_CP_1005_H1440"), bau_day(3, candidate)[0][155][0], abs_tol=1e-15)
    assert math.isclose(_fixture_float("INC_LAT_CP_2200_H1440"), inc[9][0], abs_tol=1e-15)
    fixture = FIXTURE.read_text()
    for expected in ("('EDGE','LATENCY','THRESHOLD',0.73),('EDGE','LATENCY','HAZARD',0.0006944444444444445)",
                     "('EDGE','JITTER','THRESHOLD',0.5)", "('SITE','WIRELESS_AP_DROP','THRESHOLD',0.61)",
                     "('EDGE','BAU_ALARM_RATE',14),('EDGE','THRESHOLD_CAPPED',1)", "(1440,1,2,0.75),(1440,1,3,0.75)",
                     "'BOCPD_BAU_D3','EDGE',1000,1,0", "(1,2,'SITE',0.6),(1,3,'SITE',0.6)",
                     "(7,4,'EDGE',0.99985)",
                     "('THRESHOLD',0.9999),('HAZARD',0.003472222222222222),\n"
                     "            ('BAU_ALARM_RATE',0),('THRESHOLD_CAPPED',0)"):
        assert expected in fixture, expected
    assert math.isclose(0.0006944444444444445, candidate)
    assert 4 * len(edge_ticks(3)) == 80 and "EQUAL_NULL(V_CAND_ROWS:EDGE::NUMBER,80)" in fixture
    assert "EQUAL_NULL(V_AFTER_CAL:reason::VARCHAR,'MODEL_PARAMETER_VERSION_IMMUTABLE')" in fixture


def test_bocpd_hazard_contracts():
    sql = re.sub(r"\s+", " ", MIGRATION.read_text()).upper()
    procedures = sql.split("CREATE OR REPLACE PROCEDURE ")
    filter_sql = next(p for p in procedures if p.startswith("QOE_V2_BOCPD_FILTER"))
    assert "LN(1-:V_HAZARD)" not in filter_sql and "LN(1-H)" in filter_sql and "GROUP BY SERIES_ID,M,H" in filter_sql
    assert "COALESCE(:V_CANDIDATE_HAZARD,HZ.PARAMETER_VALUE,:V_HAZARD) AS H" in filter_sql
    assert "HZ.ENTITY_GRAIN=O.ENTITY_GRAIN AND HZ.ENTITY_ID=O.METRIC" in filter_sql
    assert "S.METRIC IN ('LATENCY','JITTER','WIRELESS_AP_DROP')" in filter_sql  # decision 150: LOSS_PKTS left to M1
    assert "1::FLOAT/P_HAZARD_TICKS" in filter_sql
    day = next(p for p in procedures if p.startswith("QOE_V2_TRAIN_BOCPD_HAZARD_DAY"))
    for expected in ("'BOCPD_HAZARD_CANDIDATE_INVALID'", "'BOCPD_DAY_REQUIRED'", "'MODEL_PARAMETER_VERSION_IMMUTABLE'",
                     "P_HAZARD_TICKS<289 OR P_HAZARD_TICKS>100000"):
        assert expected in day, expected
    calibrate_sql = next(p for p in procedures if p.startswith("QOE_V2_CALIBRATE_BOCPD"))
    assert "HAVING COUNT(DISTINCT D.BAU_RUN_KEY)=7" in calibrate_sql
    assert "COALESCE(R.STATE_ROWS,0)=COALESCE(B.STATE_ROWS,0)" in calibrate_sql
    assert "(990+ROW_NUMBER() OVER (ORDER BY NULL))::FLOAT/1000 FROM TABLE(GENERATOR(ROWCOUNT=>9))" in calibrate_sql
    assert "(9990+ROW_NUMBER() OVER (ORDER BY NULL))::FLOAT/10000 FROM TABLE(GENERATOR(ROWCOUNT=>9))" in calibrate_sql
    assert ("S.SCORE>=T.THRESHOLD AND S.PREV_SCORE>=T.THRESHOLD AND COALESCE(S.PREV2_SCORE<T.THRESHOLD,TRUE)"
            in calibrate_sql)
    assert "PARTITION BY ENTITY_GRAIN,METRIC ORDER BY IFF(RATE<=1,0,1)" in calibrate_sql
    apply_sql = next(p for p in procedures if p.startswith("QOE_V2_RUN_BOCPD"))
    assert "AND MODEL='BOCPD' AND METRIC='ALARM' AND ENTITY_ID='*'); IF (V_GRAIN_ONLY_ROWS>0) THEN" in apply_sql
    assert "COALESCE(S.PREV_CP_PROB>=T.PARAMETER_VALUE,FALSE)" in apply_sql and "T.ENTITY_ID=S.METRIC" in apply_sql
