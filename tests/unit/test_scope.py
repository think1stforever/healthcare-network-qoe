import pytest

from observe_ingest.scope import predicate_hash, validate_route_opal


@pytest.mark.parametrize("projection,fields", [
    ("pick_col test_time:row_start_time(), scout_id", ("test_time", "scout_id")),
    ("filter logicalId = \"edge-1\"\npick_col valid_from:row_start_time(), valid_to:row_end_time(), logicalId",
     ("valid_from", "valid_to", "logicalId")),
])
def test_exact_time_aliases_require_the_pinned_projection(projection, fields):
    assert validate_route_opal(
        projection, scope_kind="approved_projection", approved_filter=projection,
        approved_fields=fields, approved_opal_sha256=predicate_hash(projection),
    ) == projection
    for digest in (None, "0" * 64):
        with pytest.raises(ValueError):
            validate_route_opal(projection, scope_kind="approved_projection", approved_fields=fields,
                                approved_opal_sha256=digest)


@pytest.mark.parametrize("expression", [
    "test_time:row_end_time()", "valid_from:timestamp", "valid_to:now()",
    "test_time:coalesce(timestamp, row_start_time())", "other:row_start_time()",
    "test_time: row_start_time()", "test_time:row_start_time() | filter true",
])
def test_time_aliases_do_not_enable_other_expressions(expression):
    projection = "pick_col " + expression
    with pytest.raises(ValueError):
        validate_route_opal(projection, scope_kind="approved_projection",
                            approved_fields=(expression.split(":")[0],),
                            approved_opal_sha256=predicate_hash(projection))


def test_historical_plain_pick_col_needs_no_alias_hash():
    projection = "filter scout_id = \"1\"\npick_col test_time, scout_id"
    assert validate_route_opal(projection, scope_kind="approved_projection",
                               approved_fields=("test_time", "scout_id")) == projection
