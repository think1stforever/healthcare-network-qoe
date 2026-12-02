from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DESCRIPTION_LIMIT = 255
RESOURCE = re.compile(r'resource "observe_service_account" "[^"]+" \{(.*?)\n\}', re.S)
DESCRIPTION = re.compile(r'^\s*description\s*=\s*"((?:[^"\\]|\\.)*)"', re.M)


def service_account_descriptions() -> list:
    found = []
    for path in sorted((ROOT / "infra").rglob("*.tf")):
        if ".terraform" in path.parts:
            continue
        for block in RESOURCE.findall(path.read_text(encoding="utf-8")):
            match = DESCRIPTION.search(block)
            if match:
                found.append((path.relative_to(ROOT).as_posix(), match.group(1)))
    return found


def rendered_length(description: str) -> int:
    return len(re.sub(r"\$\{[^}]+\}", "x" * 32, description))


def test_every_service_account_description_fits_the_observe_limit():
    descriptions = service_account_descriptions()
    assert len(descriptions) >= 1
    lengths = [(path, rendered_length(text)) for path, text in descriptions]
    too_long = [(path, length) for path, length in lengths if length > DESCRIPTION_LIMIT]
    assert too_long == []
