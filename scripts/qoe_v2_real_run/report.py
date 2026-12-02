"""Static HTML report of the real-run summaries (decision 139): python -m scripts.qoe_v2_real_run.report
--input artifacts/qoe-v2-real-run.json --output report/qoe-v2-real-run-report.html

Reads only output that passes the real-run redaction gate (aggregate-only: codes, counts, times; no site, edge, link or
path IDs, no reason text) and renders the model and/or replay summary it contains. Plotly is inlined once, so the file
opens offline. Writes nothing when the output has no summary (a check, or a run that stopped early).
"""
import argparse
import html
import json
from collections import defaultdict
from pathlib import Path

import plotly.graph_objects as go

from scripts.qoe_live_run import (
    QOE_V2_REAL_RUN_MODEL_SUMMARY_COLUMNS,
    QOE_V2_REAL_RUN_REPLAY_SUMMARY_COLUMNS,
    _valid_qoe_v2_real_run,
)

STATUS_COLORS = {"OK": 0, "SKIPPED": 1, "NO_DATA": 2, "BLOCKED": 3, "FAILED": 4}


def summaries(output):
    """(model summary, replay summary) found in one runner output; either may be None."""
    if not _valid_qoe_v2_real_run(output):
        raise ValueError("output does not pass the real-run redaction gate")
    result = output["result"]
    candidates = [result, result.get("summary"), (result.get("run") or {}).get("summary")]
    found = [c for c in candidates if isinstance(c, dict)]
    model = next((c for c in found if set(c) == set(QOE_V2_REAL_RUN_MODEL_SUMMARY_COLUMNS)), None)
    replay = next((c for c in found if set(c) == set(QOE_V2_REAL_RUN_REPLAY_SUMMARY_COLUMNS)), None)
    return model, replay


def _number(value):
    return None if value is None else float(value)


def table(title, header, rows):
    head = "".join(f"<th>{html.escape(h)}</th>" for h in header)
    body = "".join("<tr>" + "".join(f"<td>{html.escape('' if c is None else str(c))}</td>" for c in r) + "</tr>"
                   for r in rows)
    return f"<h3>{html.escape(title)}</h3><table><tr>{head}</tr>{body or '<tr><td>no rows</td></tr>'}</table>"


def stacked(title, rows, x, group, y, xaxis):
    """Stacked bars of column y by column x, one trace per value of column `group`."""
    traces = defaultdict(lambda: ([], []))
    for r in rows:
        traces[r[group] or "NULL"][0].append(r[x] or "NULL")
        traces[r[group] or "NULL"][1].append(_number(r[y]))
    fig = go.Figure([go.Bar(name=name, x=xs, y=ys) for name, (xs, ys) in sorted(traces.items())])
    fig.update_layout(title=title, barmode="stack", xaxis_title=xaxis, yaxis_title="count", height=380)
    return fig


def bars(title, rows, x, y, xaxis):
    fig = go.Figure([go.Bar(x=[r[x] for r in rows], y=[_number(r[y]) for r in rows])])
    fig.update_layout(title=title, xaxis_title=xaxis, yaxis_title="count", height=340)
    return fig


def status_grid(rows):
    """Tick x stage grid of the last status per (tick, stage)."""
    last = {(tick, stage): status for tick, stage, status in rows}
    ticks, stages = sorted({t for t, _ in last}), sorted({s for _, s in last})
    text = [[last.get((t, s), "") for t in ticks] for s in stages]
    z = [[STATUS_COLORS.get(v, 5) if v else None for v in row] for row in text]
    fig = go.Figure(go.Heatmap(x=ticks, y=stages, z=z, text=text, hovertemplate="%{x}<br>%{y}: %{text}<extra></extra>",
                               zmin=0, zmax=5, showscale=False, colorscale=[
                                   [0, "#2e7d32"], [0.2, "#9e9e9e"], [0.4, "#fbc02d"], [0.6, "#ef6c00"],
                                   [0.8, "#c62828"], [1, "#6a1b9a"]]))
    fig.update_layout(title="Stage status by tick (green OK, grey SKIPPED, yellow NO_DATA, orange BLOCKED, red FAILED)",
                      height=200 + 30 * len(stages), xaxis_title="tick end (UTC)")
    return fig


def score_quantiles(rows):
    fig = go.Figure([go.Scatter(x=[r[0] or "NULL" for r in rows], y=[_number(r[i]) for r in rows], mode="markers+lines",
                                name=name) for i, name in ((3, "min"), (4, "median"), (5, "mean"), (6, "max"))])
    fig.update_layout(title="Site QoE score by incident phase", xaxis_title="phase", yaxis_title="site score",
                      height=360)
    return fig


def model_section(s):
    thresholds = defaultdict(dict)
    for grain, family, name, value in s["bocpd_thresholds"]:
        thresholds[f"{grain}/{family}"][name] = value
    names = sorted({n for values in thresholds.values() for n in values})
    return [
        "<h2>Models (M1, HMM, BOCPD)</h2>",
        table("BOCPD calibration per grain and family", ["grain/family", *names],
              [[grain, *(values.get(n) for n in names)] for grain, values in sorted(thresholds.items())]),
        table("M1 thresholds per family and detector", ["family", "detector", "parameter", "value"],
              s["m1_thresholds"]),
        table("Alarms per metric and detector",
              ["metric", "detector", "preset", "alarms", "alarmed entities", "first alarm tick"],
              s["alarms_by_metric_detector"]),
        bars("Alarms per detector and metric",
             [[f"{m}/{d}/{p}", n] for m, d, p, n, *_ in s["alarms_by_metric_detector"]], 0, 1,
             "metric/detector/preset"),
        stacked("HMM filtered state by tick", s["hmm_states_by_tick"], 0, 1, 2, "tick end (UTC)"),
        bars("HMM first non-healthy tick per entity", s["hmm_first_flag_ticks"], 0, 1, "first flagged tick (UTC)"),
        bars("Sites by number of HMM-flagged edges", s["hmm_sites_by_flagged_edges"], 0, 1, "flagged edges per site"),
        table("HMM states", ["filtered", "viterbi", "guarded", "rows"], s["hmm_states"]),
        table("Series by metric, observation status and reference", ["metric", "obs status", "reference", "rows"],
              s["series_by_metric_status"]),
        table("BOCPD state per metric", ["metric", "rows", "max CP probability", "entities"],
              s["bocpd_state_by_metric"]),
        table("Parameters per model", ["model", "rows", "entities"], s["params_by_model"]),
        table("Training runs per model", ["model", "BAU days"], s["training_runs"]),
    ]


def replay_section(s):
    return [
        "<h2>v2 replay</h2>",
        table("Ticks and sources", ["ticks", "first tick", "last tick", "source rows", "late rows", "max source event"],
              s["ticks_and_sources"]),
        table("Tick status by phase", ["phase", "event lookup", "tick status", "ticks"], s["tick_status_by_phase"]),
        status_grid(s["per_tick_stage_statuses"]),
        table("Stage status counts", ["stage", "status", "calls", "rows written", "avg s", "max s"],
              s["stage_status_counts"]),
        table("Failed SQLSTATEs", ["stage", "sqlstate", "count"], s["failed_sqlstates"]),
        stacked("Availability site state by phase (rows)",
                [[f"{p}/{f}", st, n] for p, f, st, n, _ in s["availability_site_state_by_phase"]], 0, 1, 2,
                "phase/device family"),
        stacked("Site QoE band by phase (rows)", [[p, band, n] for p, _, band, _, n, _ in s["site_qoe_state_by_phase"]],
                0, 1, 2, "phase"),
        score_quantiles(s["site_qoe_score_by_phase"]),
        table("Site QoE score by phase", ["phase", "rows", "scored", "min", "median", "mean", "max", "mean confidence"],
              s["site_qoe_score_by_phase"]),
        stacked("Component state by phase (site rows)",
                [[f"{p}/{c}", st, n] for p, c, st, n, _ in s["component_state_by_phase"]], 0, 1, 2, "phase/component"),
        stacked("Coverage status by phase", [[f"{p}/{c}", st, n] for p, c, st, _, n in s["coverage_status_by_phase"]],
                0, 1, 2, "phase/component"),
        table("Snapshots by output grain", ["grain", "snapshots", "ticks", "output rows", "distinct hashes",
                                            "empty snapshots"], s["snapshots_by_grain"]),
    ]


def render(output, title):
    model, replay = summaries(output)
    if model is None and replay is None:
        return None
    parts, plotly_included = [], False
    for part in (model_section(model) if model else []) + (replay_section(replay) if replay else []):
        if isinstance(part, go.Figure):
            part = part.to_html(full_html=False, include_plotlyjs=not plotly_included)
            plotly_included = True
        parts.append(part)
    style = ("body{font-family:sans-serif;margin:24px}table{border-collapse:collapse;margin:8px 0 24px}"
             "td,th{border:1px solid #ccc;padding:3px 8px;font-size:13px}th{background:#f3f3f3}")
    return (f"<!DOCTYPE html><html><head><meta charset='utf-8'><title>{html.escape(title)}</title>"
            f"<style>{style}</style></head><body><h1>{html.escape(title)}</h1>"
            "<p>INC0010001, DEV. Aggregate-only: codes, counts and tick times; no site, edge, link or path IDs.</p>"
            + "".join(parts) + "</body></html>")


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--title", default="QoE v2 real run")
    args = parser.parse_args(argv)
    page = render(json.loads(args.input.read_text()), args.title)
    if page is None:
        print("QoE v2 real-run report: no summary in the output")
        return 0
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(page, encoding="utf-8")
    print(f"QoE v2 real-run report: {args.output.name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
