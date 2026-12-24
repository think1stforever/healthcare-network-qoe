"""Pure-Python oracles and source-contract checks for the M1 model-series SQL."""

import math
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MIGRATION = ROOT / "db/migrations/R__QOE_V2_85_model_series.sql"


def _cusum(values, reference=1.0):
    """Mirror SQL's running sum and subtraction of its running negative minimum."""
    cumulative = 0.0
    floor = 0.0
    result = []
    for value in values:
        cumulative += value - reference
        floor = min(floor, cumulative)
        result.append(cumulative - floor)
    return result


def _page_hinkley(values, delta=0.5):
    """Mirror the inclusive running mean, cumulative PH value, then running range."""
    total = 0.0
    ph_value = 0.0
    ph_floor = 0.0
    result = []
    for count, value in enumerate(values, start=1):
        total += value
        running_mean = total / count
        ph_value += value - running_mean - delta
        ph_floor = min(ph_floor, ph_value)
        result.append(ph_value - ph_floor)
    return result


def _ewma_moments(values, alpha=0.3):
    """Return the SQL's weighted first and second moments over all prior observations."""
    moments = []
    for index in range(len(values)):
        mean = alpha * sum(values[j] * (1 - alpha) ** (index - j) for j in range(index + 1))
        second = alpha * sum(values[j] ** 2 * (1 - alpha) ** (index - j) for j in range(index + 1))
        moments.append((mean, second, max(0.0, second - mean**2)))
    return moments


def _heartbeat_contribution(missed, p0):
    """Bernoulli log-likelihood contribution for the configured null and p1=0.5."""
    return math.log(0.5 / p0) if missed else math.log(0.5 / (1 - p0))


def _compact(text):
    return re.sub(r"\s+", " ", text).upper()


def _procedure(sql, name):
    start = sql.index(f"CREATE OR REPLACE PROCEDURE {name}")
    end = sql.find("CREATE OR REPLACE PROCEDURE ", start + 1)
    return sql[start:] if end < 0 else sql[start:end]


def test_cusum_oracle_uses_reference_one_and_nonnegative_running_floor():
    values = [0.5, 1.0, 2.0, 4.0, 1.0, 5.0]
    stats = _cusum(values)
    assert stats == [0.0, 0.0, 1.0, 4.0, 4.0, 8.0]
    assert not (stats[3] > 4.0)  # SQL alarm comparison is strict.
    assert stats[5] > 4.0


def test_page_hinkley_oracle_uses_inclusive_running_mean_and_minimum_range():
    stats = _page_hinkley([1.0] * 24 + [20.0])
    assert stats[:24] == [0.0] * 24
    assert math.isclose(stats[24], 17.74)
    assert stats[23] == 0.0  # Reaching MIN_SAMPLES alone does not alarm.
    assert stats[24] > 8.0


def test_ewma_oracle_tracks_weighted_moments_without_truncating_history():
    moments = _ewma_moments([1.0, 2.0, 3.0])
    assert all(math.isclose(row[0], expected) for row, expected in zip(moments, [0.3, 0.81, 1.467]))
    assert math.isclose(moments[2][1], 3.687)
    assert math.isclose(moments[2][2], 1.534911)

    long_run = _ewma_moments([10.0] + [0.0] * 48)
    assert math.isclose(long_run[48][0], 0.3 * 10.0 * 0.7**48)
    assert long_run[48][0] > 0.0


def test_heartbeat_bernoulli_oracle_is_signed_log_likelihood_ratio():
    assert math.isclose(_heartbeat_contribution(True, 0.1), math.log(5.0))
    assert math.isclose(_heartbeat_contribution(False, 0.1), math.log(0.5 / 0.9))
    assert _heartbeat_contribution(True, 0.1) > 0
    assert _heartbeat_contribution(False, 0.1) < 0
    assert math.isclose(_heartbeat_contribution(True, 0.002), math.log(250.0))


def test_sql_fixture_step_alarm_tick_and_detector_values_match_oracles():
    z = math.log(2.0) / 0.05
    values = [0.0] * 24 + [z]
    cusum = _cusum(values)
    ph = _page_hinkley(values)
    ewma = _ewma_moments(values)
    assert next(i for i, value in enumerate(cusum) if value > 4.0) == 24
    assert next(i for i, value in enumerate(ph) if i + 1 >= 24 and value > 8.0) == 24
    threshold = 3.5 * math.sqrt(0.3 / (2.0 - 0.3))
    assert next(i for i, row in enumerate(ewma) if row[0] > threshold) == 24
    assert math.isclose(cusum[24], 12.862943611198904, abs_tol=1e-12)
    assert math.isclose(ph[24], 12.808425866750948, abs_tol=1e-12)
    assert math.isclose(ewma[24][0], 4.1588830833596715, abs_tol=1e-12)
    fixture = (ROOT / "db/tests/qoe_v2/fixtures/F__QOE_V2_85_model_series.sql").read_text()
    for expected in ("CUSUM_ORACLE_MISMATCH", "PH_ORACLE_MISMATCH", "EWMA_ORACLE_MISMATCH", "2026-09-15 23:20:00"):
        assert expected in fixture


def test_model_tables_keep_series_and_change_identity_contracts():
    sql = MIGRATION.read_text()
    contracts = {
        "QOE_V2_MODEL_PARAM": (
            "MODEL_PARAMETER_VERSION MODEL ENTITY_GRAIN ENTITY_ID METRIC DIRECTION UTC_HOUR "
            "PARAMETER_NAME PARAMETER_VALUE SAMPLE_COUNT TRAINING_RUN_KEY TRAINING_INPUT_CONTEXT_HASH "
            "PARAMETER_STATUS CREATED_AT_UTC",
            "PRIMARY KEY (MODEL_PARAMETER_VERSION, MODEL, ENTITY_GRAIN, ENTITY_ID, METRIC, DIRECTION, "
            "UTC_HOUR, PARAMETER_NAME)",
        ),
        "QOE_V2_MODEL_SERIES": (
            "RUN_KEY MODEL_PARAMETER_VERSION TRAINING_RUN_KEY TICK_END_UTC ENTITY_GRAIN ENTITY_ID SITE_CODE "
            "METRIC DIRECTION RAW_VALUE REFERENCE_KIND REF_CENTER REF_SCALE Z_VALUE OBS_STATUS PARAMETER_STATUS",
            "PRIMARY KEY (RUN_KEY, MODEL_PARAMETER_VERSION, TICK_END_UTC, ENTITY_GRAIN, ENTITY_ID, METRIC, DIRECTION)",
        ),
        "QOE_V2_MODEL_CHANGE": (
            "RUN_KEY MODEL_PARAMETER_VERSION TRAINING_RUN_KEY TICK_END_UTC ENTITY_GRAIN ENTITY_ID SITE_CODE "
            "METRIC DIRECTION DETECTOR PRESET STAT_VALUE THRESHOLD ALARM EWMV REASON_CODE PARAMETER_STATUS",
            "PRIMARY KEY (RUN_KEY, MODEL_PARAMETER_VERSION, TICK_END_UTC, ENTITY_GRAIN, ENTITY_ID, METRIC, "
            "DIRECTION, DETECTOR, PRESET)",
        ),
    }
    for table, (fields, key) in contracts.items():
        definition = re.search(rf"CREATE TABLE IF NOT EXISTS {table} \((.*?)\);", sql, re.S)
        assert definition, table
        body = _compact(definition.group(1))
        assert all(field in body for field in fields.split()), table
        assert _compact(key) in body, table


def test_training_sql_defines_detector_and_heartbeat_parameters():
    sql = _compact(_procedure(MIGRATION.read_text(), "QOE_V2_TRAIN_MODELS"))
    for contract in (
        "('CUSUM','K',1.0)",
        "('CUSUM','H',4.0)",
        "('PAGE_HINKLEY','DELTA',0.5)",
        "('PAGE_HINKLEY','LAMBDA',8.0)",
        "('PAGE_HINKLEY','MIN_SAMPLES',24.0)",
        "('EWMA','ALPHA',0.3)",
        "('EWMA','L',3.5)",
        "('HEARTBEAT','P1',0.5)",
        "MODEL='M1'",
        "MODEL IN ('BASELINE','WIRELESS','HEARTBEAT','DETECTOR')",
        "LEAST(1-PARAMS.EPSILON,GREATEST(H.MISSES/NULLIF(H.N,0),PARAMS.EPSILON,0.002)) AS P0",
        "P0_HIGH_CLAMPED",
        "IFF(H.MISSES/NULLIF(H.N,0)<0.01,3,IFF(H.MISSES/NULLIF(H.N,0)<0.05,5,8)) AS K_E",
        "(K_E-0.5)*LN(0.5/P0)",
    ):
        assert contract in sql


def test_series_sql_maps_edge_transforms_and_baseline_reference_fallback():
    sql = _compact(_procedure(MIGRATION.read_text(), "QOE_V2_RUN_MODELS"))
    for contract in (
        "'LATENCY' AS METRIC",
        "IFF(F.AVG_LATENCY_MS>0,LN(F.AVG_LATENCY_MS),NULL) AS VALUE",
        "'JITTER',F.AVG_JITTER_MS,F.AVG_JITTER_MS",
        "'LOSS_PKTS',F.LOST_PKTS_SUM,LN(1+F.LOST_PKTS_SUM),F.N_LOSS_SAMPLES",
        "IFF(H.CENTER IS NOT NULL AND H.SCALE>0,H.CENTER,B.CENTER) AS CENTER",
        "IFF(H.CENTER IS NOT NULL AND H.SCALE>0,H.SCALE,B.SCALE) AS SCALE",
        "'BAU_EDGE_DIRECTION_HOUR','EDGE_DIRECTION_FALLBACK'",
        (
            "IFF(N>0 AND VALUE IS NOT NULL AND RAW_VALUE IS NOT NULL AND SCALE>0 AND GUARDED=0,"
            "(VALUE-CENTER)/SCALE,NULL) AS Z_VALUE"
        ),
        (
            "IFF(GUARDED IS NULL,'GUARD_STATE_UNKNOWN',IFF(GUARDED=1,'GUARDED',IFF(N=0 OR RAW_VALUE IS NULL OR "
            "VALUE IS NULL OR CENTER IS NULL OR SCALE IS NULL,'MISSING','OBSERVED')))"
        ),
        "'BAU_HEARTBEAT_MISS_RATE',P.PARAMETER_VALUE,1",
        (
            "IFF(P.PARAMETER_VALUE IS NULL OR P.PARAMETER_VALUE<=0 OR P.PARAMETER_VALUE>=0.5 OR "
            "COALESCE(PC.PARAMETER_VALUE,0)=1,NULL, IFF(F.N_SUCCESS_POLLS=0,"
            "LN(0.5/P.PARAMETER_VALUE),LN(0.5/(1-P.PARAMETER_VALUE))))"
        ),
        (
            "IFF(G.GUARDED=0 AND F.AP_DEVICE_COUNT IS NOT NULL AND P.PARAMETER_VALUE>0,"
            "(1-F.AP_DEVICE_COUNT/P.PARAMETER_VALUE)/ "
            "GREATEST(0.05,(R.PARAMETER_VALUE-Q.PARAMETER_VALUE)/(2.563*NULLIF(P.PARAMETER_VALUE,0))),NULL)"
        ),
        (
            "IFF(G.GUARDED IS NULL,'GUARD_STATE_UNKNOWN',IFF(G.GUARDED=1,'GUARDED',"
            "IFF(F.AP_DEVICE_COUNT IS NULL OR P.PARAMETER_VALUE IS NULL OR P.PARAMETER_VALUE<=0 "
            "OR Q.PARAMETER_VALUE IS NULL OR R.PARAMETER_VALUE IS NULL,'MISSING','OBSERVED')))"
        ),
    ):
        assert contract in sql
    assert "Z_VALUE IS NOT NULL AND OBS_STATUS='OBSERVED'" in sql
    assert "IF (V_RUN_STATUS<>'VALIDATED' OR V_REPLAY_MODE NOT IN ('AS_KNOWN','AS_OF_EVENT'))" in sql


def test_detector_sql_matches_oracle_accumulators_thresholds_and_variance():
    sql = _compact(_procedure(MIGRATION.read_text(), "QOE_V2_RUN_MODELS"))
    for contract in (
        "IFF(METRIC='HEARTBEAT',Z_VALUE,Z_VALUE-(SELECT CUSUM_K FROM SETTINGS)) AS CUSUM_INCREMENT",
        "SUM(IFF(METRIC='HEARTBEAT',Z_VALUE,Z_VALUE-(SELECT CUSUM_K FROM SETTINGS))) OVER",
        "CUM_Z-LEAST(0,MIN(CUM_Z) OVER",
        "AVG(Z_VALUE) OVER",
        "SUM(Z_VALUE-RUN_MEAN-(SELECT PH_DELTA FROM SETTINGS))",
        "PH_VALUE-MIN(PH_VALUE) OVER",
        "WITH RECURSIVE S AS (",
        (
            "), EW (RUN_KEY,MODEL_PARAMETER_VERSION,TRAINING_RUN_KEY,TICK_END_UTC,ENTITY_GRAIN,ENTITY_ID,"
            "SITE_CODE,METRIC,DIRECTION,Z_VALUE,SEQ,EWMA_VALUE,EWMA_SECOND) AS ("
        ),
        "SETTINGS.EWMA_ALPHA*S.Z_VALUE+(1-SETTINGS.EWMA_ALPHA)*EW.EWMA_VALUE",
        "SETTINGS.EWMA_ALPHA*S.Z_VALUE*S.Z_VALUE+(1-SETTINGS.EWMA_ALPHA)*EW.EWMA_SECOND",
        "S.SEQ=EW.SEQ+1",
        "CUSUM_VALUE>CUSUM_THRESHOLD",
        "PH_RANGE>PH_THRESHOLD AND SEQ>=(SELECT PH_MIN_SAMPLES FROM SETTINGS)",
        "COALESCE(F.THRESHOLD,(SELECT PH_LAMBDA FROM SETTINGS)) AS PH_THRESHOLD",
        (
            "COALESCE(F.THRESHOLD,(SELECT EWMA_L FROM SETTINGS))"
            "*SQRT((SELECT EWMA_ALPHA FROM SETTINGS)/(2-(SELECT EWMA_ALPHA FROM SETTINGS)))"
        ),
        "COALESCE(H.PARAMETER_VALUE,F.THRESHOLD,(SELECT CUSUM_H FROM SETTINGS)) AS CUSUM_THRESHOLD",
        "GREATEST(0,EWMA_SECOND-EWMA_VALUE*EWMA_VALUE)",
        "'CUSUM_THRESHOLD'",
        "'PH_THRESHOLD'",
        "'EWMA_THRESHOLD'",
    ):
        assert contract in sql


def test_m1_training_serializes_with_call_ids_and_apply_requires_complete_marker():
    sql = MIGRATION.read_text()
    train = _compact(_procedure(sql, "QOE_V2_TRAIN_MODELS"))
    apply = _compact(_procedure(sql, "QOE_V2_RUN_MODELS"))
    assert "MERGE" not in train and "UPDATE " not in train
    assert "WHERE NOT EXISTS (SELECT 1 FROM QOE_V2_MODEL_TRAINING" in train
    assert "TRAINING_CALL_ID=:V_TRAINING_CALL_ID" in train
    assert "V_FINAL_CALLS<>1" in train
    assert "DUPLICATE_TRAINING" in train
    assert "V_M1_COMPLETE" in apply
    assert "TRAINING_RUN_KEY=:V_TRAINING_RUN_KEY AND TRAINING_CALL_ID=:V_TRAINING_CALL_ID" in apply
    first_delete = apply.index("DELETE FROM QOE_V2_MODEL_SERIES")
    assert first_delete < apply.index("SELECT OBJECT_CONSTRUCT_KEEP_NULL('RUN_STATUS'")


def test_guard_family_labels_match_producer_and_training_call_id_is_declared_before_begin():
    sql = MIGRATION.read_text()
    train = _compact(_procedure(sql, "QOE_V2_TRAIN_MODELS"))
    assert train.index("DECLARE") < train.index("BEGIN") < train.index("V_TRAINING_CALL_ID := MD5(")
    assert "SOURCE_FAMILY='WIRELESS'" not in _compact(sql)
    assert _compact(sql).count("G.SOURCE_FAMILY='WIRELESS_SITE'") == 2


def test_feature_reads_match_full_selector_and_end_labelled_window():
    sql = _compact(MIGRATION.read_text())
    assert sql.count("JOIN QOE_V2_RUN_FEATURE_SOURCE") == sql.count("FEATURE_CONTEXT_HASH=")
    for alias, feature in (("M", "F"), ("GM", "G"), ("TS", "T")):
        assert f"{alias}.OPAL_SHA256={feature}.OPAL_SHA256" in sql
        assert f"{feature}.TICK_END_UTC>{alias}.FEATURE_WINDOW_START_UTC" in sql
    assert ">=:V_WINDOW_START_UTC" not in sql and "<:V_WINDOW_END_UTC" not in sql
    assert "TICK_END_UTC>:V_WINDOW_START_UTC" in sql and "TICK_END_UTC<=:V_WINDOW_END_UTC" in sql


def test_unknown_guard_state_is_excluded_and_m1_deletes_only_its_metrics():
    sql = _compact(MIGRATION.read_text())
    assert sql.count("'GUARD_STATE_UNKNOWN'") == 3
    assert "COALESCE(G.GUARDED,0)" not in sql
    assert sql.count("AND G.SOURCE_FAMILY='SDWAN_EDGE' AND COALESCE(G.GUARDED,1)=1)") == 4
    # training (per BAU day) and apply, each reading this run's guard pin and the previous BAU day's pin
    assert sql.count("IFF(G.STALE_SHARE IS NULL,1,0) AS UNKNOWN_SHARE") == 4
    assert sql.count("IFF(UNKNOWN_SHARE=1,-1,0)) AS STATE_VALUE") == 2
    assert sql.count("NULLIF(LAST_VALUE(E.STATE_VALUE) IGNORE NULLS OVER") == 2
    apply = _compact(_procedure(MIGRATION.read_text(), "QOE_V2_RUN_MODELS"))
    assert apply.count("DELETE FROM QOE_V2_MODEL_CHANGE") == apply.count(
        "AND METRIC IN ('LATENCY','JITTER','LOSS_PKTS','HEARTBEAT','WIRELESS_AP_DROP') "
        "AND DETECTOR IN ('CUSUM','PAGE_HINKLEY','EWMA')"
    ) == 2  # M1 deletes only its own detectors' rows (M3 BOCPD writes rows for the same metrics)


def test_training_pools_seven_tiling_bau_day_runs():
    train = _compact(_procedure(MIGRATION.read_text(), "QOE_V2_TRAIN_MODELS"))
    assert "QOE_V2_TRAIN_MODELS(P_BAU_RUN_KEYS ARRAY, P_MODEL_PARAMETER_VERSION VARCHAR)" in train
    for reason in ("'BAU_DAY_MISSING'", "'BAU_DAYS_OVERLAP'", "'BAU_RUN_CONTEXT_REQUIRED'"):
        assert reason in train
    assert "R.WINDOW_END_UTC=DATEADD(DAY,1,R.WINDOW_START_UTC)" in train
    assert "GET_IGNORE_CASE(V_SET,'N_VALID')::NUMBER<>V_N" in train
    loop = train.split("FOR D IN 1 TO 7 DO", 1)[1]
    assert loop.count("EFFECTIVE_FROM_UTC<=:V_DAY_START_UTC") == 4
    assert "IF (V_N_DAYS<>7) THEN" in train
    assert "FOR D IN 1 TO 7 DO" in train
    assert "INSERT INTO QOE_V2_MODEL_TRAINING_RUN" in train
    assert train.count(
        "FROM QOE_V2_MODEL_TRAINING_SAMPLE WHERE TRAINING_CALL_ID=:V_TRAINING_CALL_ID AND SAMPLE_KIND="
    ) == 3
    assert "P_BAU_RUN_KEY," not in train and ":P_BAU_RUN_KEY " not in train


def test_edge_quality_is_optional_for_m1_training_and_apply():
    sql = MIGRATION.read_text()
    train = _compact(_procedure(sql, "QOE_V2_TRAIN_MODELS"))
    apply = _compact(_procedure(sql, "QOE_V2_RUN_MODELS"))
    assert "V_PINNED_PAIRS<>21 OR V_PINNED_ROWS<>21 OR V_EDGE_QUALITY_DAYS NOT IN (0,7)" in train
    assert "V_COMPLETE_MODELS<>IFF(V_EDGE_QUALITY_DAYS=0,3,4)" in train
    assert ("(V_REPLAY_MODE='AS_OF_EVENT' AND V_PINNED_INPUTS<>3) OR "
            "(V_REPLAY_MODE='AS_KNOWN' AND V_PINNED_INPUTS<>2)") in apply
    assert ("'RUN','*','*',M.METRIC,'*', NULL,'EDGE_QUALITY_NOT_PINNED',NULL,NULL,NULL,'NO_DATA','PROVISIONAL' "
            "FROM VALUES ('LATENCY'),('JITTER'),('LOSS_PKTS') AS M(METRIC) "
            "WHERE :V_EDGE_QUALITY_PINS=0") in apply
    for procedure in (train, apply):
        assert "IN ('QOE_FEAT_SDWAN_EDGE_QUALITY_5M'," not in procedure
        assert "'DIAGNOSTIC_CODE',IFF(" in procedure


def _onsets(per_entity_days, threshold):
    """Onsets: ticks above the threshold whose previous tick of the same day run was not (strict comparison)."""
    count = 0
    for days in per_entity_days:
        for seq in days:
            count += sum(1 for i, v in enumerate(seq) if v is not None and v > threshold
                         and (i == 0 or seq[i - 1] is None or seq[i - 1] <= threshold))
    return count


def _calibrate(per_entity_days, default, scale=1.0):
    for step in range(81):
        if _onsets(per_entity_days, default * 1.1**step * scale) / len(per_entity_days) <= 1:
            return default * 1.1**step, 0
    return default * 1.1**80, 1


M1_CAL_WORLD = {
    ("LATENCY", "CUSUM"): ([[[0.0, 13.0, 0.0, 14.0, 0.0]]], 4.0, 1.0),
    ("LATENCY", "PAGE_HINKLEY"): ([[[None] * 23 + [9.0, 0.0, 10.0]]], 8.0, 1.0),
    ("JITTER", "EWMA"): ([[[1.6, 0.0, 1.7]]], 3.5, math.sqrt(0.3 / 1.7)),
    ("LOSS_PKTS", "CUSUM"): ([[[1e9, 0.0, 1e9]]], 4.0, 1.0),
}


def test_m1_calibration_oracle_matches_fixture_expectations():
    expected = {("LATENCY", "CUSUM"): (4 * 1.1**13, 0), ("LATENCY", "PAGE_HINKLEY"): (8 * 1.1**2, 0),
                ("JITTER", "EWMA"): (3.5 * 1.1, 0), ("LOSS_PKTS", "CUSUM"): (4 * 1.1**80, 1)}
    for family, (days, default, scale) in M1_CAL_WORLD.items():
        value, capped = _calibrate(days, default, scale)
        assert math.isclose(value, expected[family][0]) and capped == expected[family][1], family
    assert math.isclose(3.85 * math.sqrt(0.3 / 1.7), 1.6173234970523513)
    unmasked = [[[0.0] * 9 + [100.0] + [0.0] * 13 + [9.0, 0.0, 10.0]]]
    assert math.isclose(_calibrate(unmasked, 8.0)[0], 8 * 1.1**3)
    incident_cusum_2320 = math.log(2.0) / 0.05 - 1.0
    assert 4.0 < incident_cusum_2320 < 4 * 1.1**13
    fixture = (ROOT / "db/tests/qoe_v2/fixtures/F__QOE_V2_85_model_series.sql").read_text()
    for literal in (
        "13.809084857572415", "9.680000000000001", "'THRESHOLD',3.85",
        "8193.600858341917", "1.6173234970523513", "M1_CALIBRATION_THRESHOLDS_WRONG",
    ):
        assert literal in fixture


def test_m1_calibration_contract():
    sql = _compact(_procedure(MIGRATION.read_text(), "QOE_V2_CALIBRATE_M1"))
    for contract in (
        "QOE_V2_CALIBRATE_M1(P_BAU_RUN_KEYS ARRAY, P_MODEL_PARAMETER_VERSION VARCHAR)",
        "TABLE(GENERATOR(ROWCOUNT=>81))",
        "*POWER(1.1::FLOAT,G.STEP) AS PARAMETER_VALUE",
        "S.EWMA_L*SQRT(S.EWMA_ALPHA/(2-S.EWMA_ALPHA))",
        "COUNT_IF(X.STAT>C.STAT_THRESHOLD AND COALESCE(X.PREV_STAT<=C.STAT_THRESHOLD,TRUE))/C.N_ENTITIES AS RATE",
        "MAX(IFF(X.DETECTOR='PAGE_HINKLEY' AND X.SEQ<S.PH_MIN_SAMPLES,NULL,X.STAT_VALUE))",
        "COALESCE(MIN(IFF(RATE<=1,STEP,NULL)),80) AS STEP",
        "'M1_CALIBRATION',METRIC,'*',DETECTOR,'*','*'",
        "'BAU_MODEL_RESCORE_FAILED'",
    ):
        assert contract in sql, contract
    assert "MERGE" not in sql and "UPDATE " not in sql
