import re
from pathlib import Path

OPAL = Path(__file__).parents[1] / "infra" / "prod" / "teams" / "controlup" / "opal" / "controlup_scout.opal.tftpl"


def _verb_blocks(text):
    blocks = {}
    current = None
    for line in text.splitlines():
        if line and not line[0].isspace():
            current = line.split()[0]
            blocks.setdefault(current, []).append(line)
        elif current:
            blocks[current].append(line)
    return {verb: "\n".join(lines) for verb, lines in blocks.items()}


def test_scout_dataset_projects_the_reconciled_status():
    text = OPAL.read_text(encoding="utf-8")
    blocks = _verb_blocks(text)

    assert re.search(r"\bstatus:\s+string\(_c_records_array_value\.status\)", blocks["make_col"])
    assert re.search(r"^\s+status,?\s*$", blocks["pick_col"], re.M)
    assert re.search(r"^\s+status,\s*$", blocks["make_resource"], re.M)


def test_scout_dataset_key_and_label_are_unchanged():
    blocks = _verb_blocks(OPAL.read_text(encoding="utf-8"))

    assert "primary_key(scout_id)" in blocks["make_resource"]
    assert "status" not in re.search(r"primary_key\([^)]*\)", blocks["make_resource"]).group(0)
    assert blocks["set_label"].strip() == "set_label scout_name"
    assert blocks["add_key"].strip() == "add_key sub_type"

ROUTING_TAGS = {
    "application_id": "applicationID",
    "assignment_group": "assignment_group",
    "incident_priority": "incident_priority",
}


def _tag_pattern(make_col_block, column):
    found = re.search(
        rf"\b{column}:\s+get_regex\(tags_text, /(.+)/, 2\)",
        make_col_block,
    )
    assert found, f"{column} is not extracted from the tags"
    return re.compile(found.group(1))


def _extract(make_col_block, column, tags):
    assert re.search(r'\btags_text:\s+array_to_string\(tags, "\\n"\)', make_col_block)
    found = _tag_pattern(make_col_block, column).search("\n".join(tags))
    return found.group(2) if found else None


def test_scout_dataset_projects_the_routing_tags_as_columns():
    blocks = _verb_blocks(OPAL.read_text(encoding="utf-8"))

    for column in ROUTING_TAGS:
        assert re.search(rf"\b{column}:\s+get_regex\(", blocks["make_col"])
        assert re.search(rf"^\s+{column},?\s*$", blocks["pick_col"], re.M)
        assert re.search(rf"^\s+{column},\s*$", blocks["make_resource"], re.M)
    assert re.search(r"^\s+tags,\s*$", blocks["pick_col"], re.M)
    assert re.search(r"^\s+tags,\s*$", blocks["make_resource"], re.M)
    assert "tags_text" not in blocks["pick_col"]


def test_routing_tag_patterns_return_the_value():
    make_col = _verb_blocks(OPAL.read_text(encoding="utf-8"))["make_col"]
    tags = [
        "applicationID=APP0001001",
        "assignment_group=EHR Support Tier 2",
        "ehrApp=EHR App - Synthetic",
        "incident_priority=5",
    ]

    assert _extract(make_col, "application_id", tags) == "APP0001001"
    assert _extract(make_col, "assignment_group", tags) == "EHR Support Tier 2"
    assert _extract(make_col, "incident_priority", tags) == "5"


def test_routing_tag_patterns_return_nothing_when_the_tag_is_absent_or_a_lookalike():
    make_col = _verb_blocks(OPAL.read_text(encoding="utf-8"))["make_col"]
    cases = (
        ["VDI=EasyPass", "ehrApp=Hyperdrive"],
        [],
        ["xapplicationID=bad", "notassignment_group=bad", "incident_priority_x=bad"],
        ['note="assignment_group=Other"', "memo=applicationID=Inside", "text, incident_priority=9"],
    )

    for tags in cases:
        for column in ROUTING_TAGS:
            assert _extract(make_col, column, tags) is None, (column, tags)


def test_routing_tag_values_keep_quotes_and_backslashes_without_json_escaping():
    make_col = _verb_blocks(OPAL.read_text(encoding="utf-8"))["make_col"]
    tags = ['assignment_group=IS "Core" Support', "applicationID=A\\B", "incident_priority=1"]

    assert _extract(make_col, "assignment_group", tags) == 'IS "Core" Support'
    assert _extract(make_col, "application_id", tags) == "A\\B"
    assert _extract(make_col, "incident_priority", tags) == "1"


def test_scout_dataset_projects_the_approval_and_status_reason():
    blocks = _verb_blocks(OPAL.read_text(encoding="utf-8"))

    assert re.search(r"\bapproved:\s+bool\(_c_records_array_value\.approved\)", blocks["make_col"])
    assert re.search(r"\bstatus_reason:\s+string\(_c_records_array_value\.status_reason\)", blocks["make_col"])
    for column in ("approved", "status_reason"):
        assert re.search(rf"^\s+{column},?\s*$", blocks["pick_col"], re.M)
        assert re.search(rf"^\s+{column},\s*$", blocks["make_resource"], re.M)
