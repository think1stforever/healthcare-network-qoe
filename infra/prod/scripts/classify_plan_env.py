#!/usr/bin/env python3
import json
import sys

SAFE_ENVIRONMENTS = frozenset({"dev", "stage"})
CHANGE_ACTIONS = frozenset({"create", "update", "delete"})


def _is_changed(change):
    return bool(set(change.get("actions") or ()) & CHANGE_ACTIONS) or bool(change.get("importing"))


def _environments(change):
    values = []
    for state in (change.get("before"), change.get("after")):
        if state is not None:
            values.append((state.get("object_tags") or {}).get("environment") or "unknown")
    return values


def deploy_environment(plan):
    gathered = []
    for entry in plan.get("resource_changes", ()):
        change = entry.get("change")
        if change and _is_changed(change):
            gathered.extend(_environments(change))
    if any(environment not in SAFE_ENVIRONMENTS for environment in gathered):
        return "prod"
    if "stage" in gathered:
        return "stage"
    return "dev"


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    with open(argv[0], encoding="utf-8") as plan_file:
        plan = json.load(plan_file)
    print(f"deploy_environment={deploy_environment(plan)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
