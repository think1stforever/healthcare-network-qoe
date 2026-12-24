import base64
import gzip
import importlib
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

try:
    import streamlit as st
    import streamlit.components.v1 as components
except ModuleNotFoundError:  # pragma: no cover - allows headless unit tests without streamlit installed
    class _StreamlitStub:
        session_state: dict = {}

        def cache_data(self, *_args, **_kwargs):
            return lambda fn: fn

        def fragment(self, *_args, **_kwargs):
            return lambda fn: fn

        def __getattr__(self, name):
            def _missing(*_args, **_kwargs):
                raise RuntimeError("streamlit is required to run the QoE SiS dashboard")
            return _missing

    st = _StreamlitStub()
    components = _StreamlitStub()

DATA_INCLUDE = "__QOE_DATA_INCLUDE__"
GZIP_PAYLOAD_THRESHOLD_BYTES = 65536
WATERMARK_POLL_SECONDS = 30
IFRAME_HEIGHT = 980
SRC = os.environ.get("QOE_SNOWFLAKE_SCHEMA_FQN", "NETOPS_DB.TELEMETRY_STG")
FULL_VIEWPORT_CSS = """
<style>
  .block-container, [data-testid="stMainBlockContainer"] {
    padding: 0.1rem 0.25rem 0rem !important;
    max-width: 100% !important;
  }
  header[data-testid="stHeader"] { display: none !important; }
  footer { display: none !important; }
  iframe[srcdoc], div[data-testid="stIFrame"] iframe, div[data-testid="stHtml"] iframe {
    height: calc(100vh - 10px) !important;
    min-height: 560px !important;
    width: 100% !important;
    border: 0 !important;
  }
</style>
"""
def _load_live_data_module():
    app_directory = str(Path(__file__).resolve().parent)
    if app_directory not in sys.path:
        sys.path.insert(0, app_directory)
    return importlib.import_module("live_data")


_LIVE_DATA = _load_live_data_module()
LATEST_FRAME_SQL = f"""
SELECT FRAME_ID
FROM {SRC}.QOE_DASHBOARD_LIVE_FRAME
WHERE STATUS = 'PUBLISHED'
ORDER BY SOURCE_AS_OF_UTC DESC, PUBLISHED_AT_UTC DESC, FRAME_ID DESC
LIMIT 1
"""
AI_CHECK_ENTITIES_SQL = _LIVE_DATA.AI_CHECK_ENTITIES_SQL
LATEST_AI_VERDICTS_SQL = _LIVE_DATA.LATEST_AI_VERDICTS_SQL
ACTIVE_CIRCUITS_SQL = _LIVE_DATA.ACTIVE_CIRCUITS_SQL
LIST_EXCLUSIONS_SQL = _LIVE_DATA.LIST_EXCLUSIONS_SQL
UPSERT_EXCLUSION_SQL = f"""
MERGE INTO {SRC}.QOE_CIRCUIT_EXCLUSION t
USING (
    SELECT ? AS EDGE_ID, ? AS LINK_ID_NORM, ? AS EDGE_NAME, ? AS ENTITY_ID, ? AS REASON,
           CURRENT_USER() AS EXCLUDED_BY,
           CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ AS NOW_UTC
) s
ON t.EDGE_ID = s.EDGE_ID AND t.LINK_ID_NORM = s.LINK_ID_NORM
WHEN MATCHED THEN UPDATE SET
    EDGE_NAME = COALESCE(s.EDGE_NAME, t.EDGE_NAME),
    ENTITY_ID = COALESCE(s.ENTITY_ID, t.ENTITY_ID),
    REASON = s.REASON,
    ACTIVE = TRUE,
    EXCLUDED_BY = s.EXCLUDED_BY,
    UPDATED_AT_UTC = s.NOW_UTC
WHEN NOT MATCHED THEN INSERT (
    EDGE_ID, LINK_ID_NORM, EDGE_NAME, ENTITY_ID, REASON, ACTIVE, EXCLUDED_BY, EXCLUDED_AT_UTC, UPDATED_AT_UTC
) VALUES (
    s.EDGE_ID, s.LINK_ID_NORM, s.EDGE_NAME, s.ENTITY_ID, s.REASON, TRUE, s.EXCLUDED_BY, s.NOW_UTC, s.NOW_UTC
)
"""
RESTORE_EXCLUSION_SQL = f"""
UPDATE {SRC}.QOE_CIRCUIT_EXCLUSION
SET ACTIVE = FALSE,
    UPDATED_AT_UTC = CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ
WHERE EDGE_ID = ? AND LINK_ID_NORM = ?
"""


def _with_ui_fetch_timestamp(data, fetched_at):
    if not isinstance(data, dict) or not isinstance(data.get("live"), dict):
        raise TypeError("dashboard data must include a live metadata object")
    if not isinstance(fetched_at, datetime) or fetched_at.tzinfo is None:
        raise ValueError("fetch timestamp must be timezone-aware")
    timestamp = fetched_at.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    return {**data, "live": {**data["live"], "last_ui_refresh_utc": timestamp}}

def _get_snowpark_session():
    return _load_live_data_module().resolve_snowpark_session(st)


V2_SHELL_HTML = '<div id="qoe-v2-host" style="width:100%;height:calc(100vh - 10px);min-height:560px;"></div>'
V2_SHELL_JS = """
export default function(component) {
  const { data, parentElement } = component;
  const setTriggerValue = typeof component.setTriggerValue === "function"
    ? component.setTriggerValue.bind(component)
    : null;
  const makeCleanup = (targetFrame) => () => {
    if (targetFrame && targetFrame._onQoeMsg && typeof window.removeEventListener === "function") {
      window.removeEventListener("message", targetFrame._onQoeMsg);
      targetFrame._onQoeMsg = null;
    }
  };
  if (!parentElement) return;
  const host = parentElement.querySelector("#qoe-v2-host") || parentElement;
  let frame = host.querySelector("iframe[data-qoe-shell='1']");
  if (!data) return frame ? makeCleanup(frame) : undefined;
  const nextRev = data.template_rev != null ? String(data.template_rev) : "";
  if (frame && nextRev && frame.getAttribute("data-qoe-rev") && frame.getAttribute("data-qoe-rev") !== nextRev) {
    makeCleanup(frame)();
    frame = null;
  }
  const markBridge = (win) => {
    if (win) {
      try { win.__QOE_DETAIL_BRIDGE__ = true; } catch (e) {}
    }
  };
  const deliverDetail = (targetFrame) => {
    if (!targetFrame || !targetFrame._pendingVerdictDetail) return;
    const win = targetFrame.contentWindow;
    markBridge(win);
    if (win && typeof win.__qoeApplyVerdictDetail === "function") {
      const det = targetFrame._pendingVerdictDetail;
      targetFrame._pendingVerdictDetail = null;
      try { win.__qoeApplyVerdictDetail(det); } catch (e) {}
    }
  };
  const applyUpdate = (win, payload, isGz) => {
    markBridge(win);
    if (win && typeof win.__applyQoeDashboardData === "function") {
      win.__applyQoeDashboardData(payload, isGz);
      return true;
    }
    return false;
  };
  if (!frame) {
    frame = document.createElement("iframe");
    frame.setAttribute("data-qoe-shell", "1");
    if (nextRev) frame.setAttribute("data-qoe-rev", nextRev);
    frame.setAttribute("tabindex", "0");
    frame.setAttribute("title", "QoE Live 5-Minute Full-Fleet Dashboard");
    frame.style.cssText = "width:100%;height:calc(100vh - 10px);min-height:560px;border:0;display:block;";
    if (data.active_verdict_detail) {
      frame._pendingVerdictDetail = data.active_verdict_detail;
    }
    const drainPending = () => {
      if (!frame) return;
      markBridge(frame.contentWindow);
      if (frame._pendingQoeUpdate) {
        const next = frame._pendingQoeUpdate;
        if (applyUpdate(frame.contentWindow, next.payload, next.isGz)) {
          frame._pendingQoeUpdate = null;
        }
      }
      deliverDetail(frame);
    };
    frame._drainPendingQoeUpdate = drainPending;
    frame.addEventListener("load", drainPending);
    if (typeof window.addEventListener === "function") {
      const onShellMsg = (ev) => {
        if (ev && ev.source === frame.contentWindow && ev.data) {
          if (ev.data.type === "qoe_shell_ready") {
            drainPending();
          } else if (ev.data.type === "qoe_action" && typeof setTriggerValue === "function") {
            setTriggerValue("qoe_action", JSON.stringify(ev.data.payload || {}));
          }
        }
      };
      frame._onQoeMsg = onShellMsg;
      window.addEventListener("message", onShellMsg);
    }
    const hasInitPayload = data.payload_gz != null || data.payload_json != null;
    let bootHtml = data.initial_html || data.shell_html || "";
    if (!data.initial_html && hasInitPayload) {
      const isInitGz = data.payload_gz != null;
      const initPayload = isInitGz ? data.payload_gz : data.payload_json;
      const marker = "<script>window.QOE_DATA = {};</script>";
      if (bootHtml.includes(marker)) {
        const injectScript = isInitGz
          ? "<script>window.__QOE_DETAIL_BRIDGE__ = true; window.QOE_DATA_GZ = "
            + JSON.stringify(initPayload)
            + "; window.QOE_DATA = undefined;</script>"
          : "<script>window.__QOE_DETAIL_BRIDGE__ = true; window.QOE_DATA = "
            + String(initPayload).replace(/&/g, "\\u0026").replace(/</g, "\\u003c").replace(/>/g, "\\u003e")
            + ";</script>";
        bootHtml = bootHtml.replace(marker, () => injectScript);
        frame._pendingQoeUpdate = null;
      } else {
        frame._pendingQoeUpdate = { payload: initPayload, isGz: isInitGz };
      }
    } else if (bootHtml.includes("</head>")) {
      bootHtml = bootHtml.replace("</head>", () => "<script>window.__QOE_DETAIL_BRIDGE__ = true;</script></head>");
    }
    frame.srcdoc = bootHtml;
    host.replaceChildren(frame);
    return makeCleanup(frame);
  }
  if (!frame._onQoeMsg && typeof window.addEventListener === "function") {
    const onShellMsg = (ev) => {
      if (ev && ev.source === frame.contentWindow && ev.data) {
        if (ev.data.type === "qoe_shell_ready") {
          if (typeof frame._drainPendingQoeUpdate === "function") frame._drainPendingQoeUpdate();
        } else if (ev.data.type === "qoe_action" && typeof setTriggerValue === "function") {
          setTriggerValue("qoe_action", JSON.stringify(ev.data.payload || {}));
        }
      }
    };
    frame._onQoeMsg = onShellMsg;
    window.addEventListener("message", onShellMsg);
  }
  markBridge(frame.contentWindow);
  if (data.active_verdict_detail) {
    frame._pendingVerdictDetail = data.active_verdict_detail;
    deliverDetail(frame);
  }
  const hasPayload = data.payload_gz != null || data.payload_json != null;
  if (!hasPayload) return makeCleanup(frame);
  const isGz = data.payload_gz != null;
  const payload = isGz ? data.payload_gz : data.payload_json;
  if (!applyUpdate(frame.contentWindow, payload, isGz)) {
    frame._pendingQoeUpdate = { payload, isGz };
  }
  return makeCleanup(frame);
}
"""
_V2_SHELL_COMPONENT = None


def _encode_dashboard_payload(data):
    payload = json.dumps(data, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    payload_bytes = payload.encode("utf-8")
    if len(payload_bytes) >= GZIP_PAYLOAD_THRESHOLD_BYTES:
        compressed = gzip.compress(payload_bytes, compresslevel=6)
        encoded = base64.b64encode(compressed).decode("ascii")
        return {"payload_gz": encoded, "payload_json": None}
    safe_json = payload.replace("&", "\\u0026").replace("<", "\\u003c").replace(">", "\\u003e")
    return {"payload_gz": None, "payload_json": safe_json}


def _get_v2_shell_component():
    global _V2_SHELL_COMPONENT
    if _V2_SHELL_COMPONENT is not None:
        return _V2_SHELL_COMPONENT
    v2_mod = getattr(getattr(st, "components", None), "v2", None)
    comp_fn = getattr(v2_mod, "component", None)
    if not callable(comp_fn):
        return None
    try:
        _V2_SHELL_COMPONENT = comp_fn(
            "qoe_live_5m_shell",
            html=V2_SHELL_HTML,
            js=V2_SHELL_JS,
            isolate_styles=False,
        )
    except Exception:
        return None
    return _V2_SHELL_COMPONENT


@st.cache_data(ttl=3600, show_spinner=False)
def _load_shell_template_html(template_mtime=0):
    template = (Path(__file__).parent / "qoe_exec.html").read_text(encoding="utf-8")
    if template.count(DATA_INCLUDE) != 1:
        raise ValueError("dashboard template must contain one live data include marker")
    return template.replace(DATA_INCLUDE, "<script>window.QOE_DATA = {};</script>", 1)


def render_html(data, encoded_info=None):
    template = (Path(__file__).parent / "qoe_exec.html").read_text(encoding="utf-8")
    if template.count(DATA_INCLUDE) != 1:
        raise ValueError("dashboard template must contain one live data include marker")
    if encoded_info is None:
        encoded_info = _encode_dashboard_payload(data)
    if encoded_info["payload_gz"] is not None:
        script = f'<script>window.QOE_DATA_GZ = "{encoded_info["payload_gz"]}";</script>'
    else:
        payload = encoded_info["payload_json"]
        escaped_payload = payload.replace("&", "\\u0026").replace("<", "\\u003c").replace(">", "\\u003e")
        script = f"<script>window.QOE_DATA = {escaped_payload};</script>"
    return template.replace(DATA_INCLUDE, script, 1)


@st.cache_data(ttl=25, show_spinner=False)
def _fetch_latest_frame_id():
    live_data = _load_live_data_module()
    rows = live_data.locked_session_sql(_get_snowpark_session(), LATEST_FRAME_SQL)
    if not rows:
        return None
    first = rows[0]
    val = first.get("FRAME_ID") if isinstance(first, dict) else first[0]
    if val is None and isinstance(first, dict):
        val = next(iter(first.values()), None)
    return str(val) if val is not None else None


@st.cache_data(ttl=25, show_spinner=False)
def _fetch_latest_ai_verdict_watermark():
    try:
        app_directory = str(Path(__file__).resolve().parent)
        if app_directory not in sys.path:
            sys.path.insert(0, app_directory)
        from live_data import fetch_latest_ai_verdict_watermark

        return fetch_latest_ai_verdict_watermark(_get_snowpark_session(), schema=SRC)
    except Exception:
        return None


@st.cache_data(max_entries=2, ttl=600, show_spinner=False)
def _load_cached_dashboard_payload(frame_id, template_mtime=0, verdict_watermark=""):
    app_directory = str(Path(__file__).resolve().parent)
    if app_directory not in sys.path:
        sys.path.insert(0, app_directory)
    from live_data import build_dashboard_data

    data = _with_ui_fetch_timestamp(build_dashboard_data(_get_snowpark_session()), datetime.now(timezone.utc))
    pub_vids = sorted({
        str(v.get("VERDICT_ID"))
        for vlist in (data.get("ai_verdicts") or {}).values()
        if isinstance(vlist, list)
        for v in vlist
        if isinstance(v, dict) and v.get("VERDICT_ID")
    })
    encoded = _encode_dashboard_payload(data)
    return {
        "html": render_html(data, encoded_info=encoded),
        "payload_gz": encoded["payload_gz"],
        "payload_json": encoded["payload_json"],
        "published_verdict_ids": pub_vids,
    }


@st.cache_data(max_entries=2, ttl=600, show_spinner=False)
def _load_cached_dashboard_html(frame_id, template_mtime=0, verdict_watermark=""):
    bundle = _load_cached_dashboard_payload(frame_id, template_mtime, verdict_watermark)
    return bundle["html"]


def load_dashboard_data():
    app_directory = str(Path(__file__).resolve().parent)
    if app_directory not in sys.path:
        sys.path.insert(0, app_directory)
    from live_data import build_dashboard_data

    return _with_ui_fetch_timestamp(build_dashboard_data(_get_snowpark_session()), datetime.now(timezone.utc))


@st.fragment(run_every=WATERMARK_POLL_SECONDS)
def watch_new_frame():
    try:
        latest_frame_id = _fetch_latest_frame_id()
        latest_verdict_wm = _fetch_latest_ai_verdict_watermark()
    except Exception:
        return
    rendered_frame_id = st.session_state.get("rendered_frame_id")
    rendered_verdict_wm = st.session_state.get("rendered_verdict_wm")
    frame_changed = bool(latest_frame_id and rendered_frame_id and latest_frame_id != rendered_frame_id)
    verdict_changed = (
        latest_verdict_wm is not None
        and rendered_verdict_wm is not None
        and latest_verdict_wm != rendered_verdict_wm
    )
    if frame_changed or verdict_changed:
        if latest_frame_id:
            st.session_state["rendered_frame_id"] = latest_frame_id
        if latest_verdict_wm is not None:
            st.session_state["rendered_verdict_wm"] = latest_verdict_wm
        st.rerun(scope="app")


def render_dashboard(frame_id=None, verdict_wm=None):
    try:
        if frame_id is None:
            frame_id = _fetch_latest_frame_id()
        if verdict_wm is None:
            verdict_wm = _fetch_latest_ai_verdict_watermark()
        st.session_state["rendered_frame_id"] = frame_id
        st.session_state["rendered_verdict_wm"] = verdict_wm
        tpl_mtime = (Path(__file__).parent / "qoe_exec.html").stat().st_mtime_ns
        bundle = _load_cached_dashboard_payload(frame_id, tpl_mtime, verdict_wm or "")
    except Exception:
        st.session_state["_qoe_v2_mounted"] = False
        st.session_state["_qoe_v2_tpl_mtime"] = None
        st.error("The warehouse refresh failed. No fixture or previous snapshot is being shown.")
        return
    pub_vids = set(bundle.get("published_verdict_ids") or [])
    st.session_state["qoe_published_verdict_ids"] = pub_vids
    active_det = st.session_state.get("_qoe_active_verdict_detail")
    if isinstance(active_det, dict):
        av_id = str(active_det.get("verdict_id") or "").strip()
        if av_id and av_id not in pub_vids:
            st.session_state.pop("_qoe_active_verdict_detail", None)
            active_det = None
    v2_shell = _get_v2_shell_component()
    if v2_shell is not None:
        prev_tpl_mtime = st.session_state.get("_qoe_v2_tpl_mtime")
        v2_mounted = bool(st.session_state.get("_qoe_v2_mounted")) and prev_tpl_mtime == tpl_mtime
        if v2_mounted:
            v2_data = {
                "template_rev": str(tpl_mtime),
                "initial_html": None,
                "shell_html": _load_shell_template_html(tpl_mtime),
                "payload_gz": bundle["payload_gz"],
                "payload_json": bundle["payload_json"],
                "active_verdict_detail": active_det,
            }
        else:
            v2_data = {
                "template_rev": str(tpl_mtime),
                "initial_html": bundle["html"],
                "shell_html": None,
                "payload_gz": None,
                "payload_json": None,
                "active_verdict_detail": active_det,
            }
            st.session_state["_qoe_v2_mounted"] = True
            st.session_state["_qoe_v2_tpl_mtime"] = tpl_mtime
        res = v2_shell(
            key="qoe_live_view",
            data=v2_data,
            height=IFRAME_HEIGHT,
            on_qoe_action_change=lambda: None,
        )
        raw_act = res.get("qoe_action") if isinstance(res, dict) else getattr(res, "qoe_action", None)
        if raw_act:
            try:
                act = json.loads(raw_act) if isinstance(raw_act, str) else raw_act
            except Exception:
                act = None
            if isinstance(act, dict) and act.get("action_type") == "load_verdict_detail":
                act_id = str(act.get("action_id") or "")
                if not act_id or st.session_state.get("_qoe_last_action_id") != act_id:
                    st.session_state["_qoe_last_action_id"] = act_id
                    req_vid = str(act.get("verdict_id") or "").strip()
                    if req_vid:
                        live_data = _load_live_data_module()
                        try:
                            det = live_data.fetch_qoe_verdict_full_detail(
                                _get_snowpark_session(),
                                req_vid,
                                allowed_verdict_ids=pub_vids,
                                schema=SRC,
                            )
                            st.session_state["_qoe_active_verdict_detail"] = {
                                "verdict_id": req_vid,
                                "status": "ok" if det else "not_found",
                                "detail": det,
                            }
                        except Exception:
                            st.session_state["_qoe_active_verdict_detail"] = {
                                "verdict_id": req_vid,
                                "status": "error",
                                "detail": None,
                            }
                        st.rerun(scope="app")
        return
    components.html(bundle["html"], height=IFRAME_HEIGHT, scrolling=True, tab_index=0)


@st.cache_data(ttl=120, show_spinner=False)
def _load_circuit_controls_data(_nonce=0):
    live_data = _load_live_data_module()
    session = _get_snowpark_session()
    prefetched = live_data.pop_prefetched_controls(session, "circuits")
    if prefetched is not None:
        return prefetched
    circuits = live_data.locked_session_dicts(session, ACTIVE_CIRCUITS_SQL)
    exclusions = live_data.locked_session_dicts(session, LIST_EXCLUSIONS_SQL)
    return circuits, exclusions


def _apply_exclusion_action(session, sql, params, rescore_now):
    live_data = _load_live_data_module()
    live_data.locked_session_sql(session, sql, params=params)
    if rescore_now:
        live_data.locked_session_sql(session, f"CALL {SRC}.SP_QOE_SCORE_HOT_5M()")
    live_data.clear_prefetched_controls(session)
    st.session_state["excl_nonce"] = st.session_state.get("excl_nonce", 0) + 1
    _fetch_latest_frame_id.clear()
    _load_cached_dashboard_payload.clear()
    _load_cached_dashboard_html.clear()
    _load_circuit_controls_data.clear()


def render_circuit_exclusion_bar():
    try:
        session = _get_snowpark_session()
        circuits, exclusions = _load_circuit_controls_data(st.session_state.get("excl_nonce", 0))
    except Exception:
        return

    n_excl = len(exclusions)
    label = f"Circuit Exclusions ({n_excl} excluded) — Retire / restore decommissioned WAN circuits"
    with st.expander(label, expanded=False):
        col_add, col_list = st.columns([1.25, 1.0], gap="large")
        with col_add:
            st.markdown("**Exclude a decommissioned or disconnected circuit**")
            avail = [c for c in circuits if not c.get("IS_EXCLUDED")]
            if not avail:
                st.info("No active WAN circuits available to exclude.")
            else:
                def _fmt_ckt(c):
                    code = str(c.get("ENTITY_ID") or "").split(":")[-1]
                    name = c.get("DISPLAY_NAME") or ""
                    stale_m = c.get("MINS_STALE") or 0
                    st_lbl = "MISSING" if stale_m >= 15 else str(c.get("LAST_STATE") or "UNKNOWN").upper()
                    link_lbl = c.get("LINK_ID_NORM")
                    return f"{code} ({name}) · {link_lbl} [{st_lbl} · {c.get('UP_24H')}/{c.get('TICKS_24H')} 24h]"

                picked = st.selectbox(
                    "Search site or circuit (down/missing circuits listed first)",
                    options=avail,
                    format_func=_fmt_ckt,
                    key="qoe_excl_pick",
                )
                reason = st.text_input(
                    "Reason (saved to audit table)",
                    placeholder="e.g., Decommissioned after circuit swap / FirstNet-only site",
                    key="qoe_excl_reason",
                )
                rescore_now = st.checkbox(
                    "Rescore live dashboard immediately (~20s)",
                    value=True,
                    key="qoe_excl_rescore",
                )
                if st.button("Exclude Circuit", type="primary", key="qoe_excl_submit"):
                    with st.spinner("Saving exclusion" + (" and rescoring live frame..." if rescore_now else "...")):
                        _apply_exclusion_action(
                            session,
                            UPSERT_EXCLUSION_SQL,
                            [
                                picked["EDGE_ID"],
                                picked["LINK_ID_NORM"],
                                picked.get("EDGE_NAME"),
                                picked.get("ENTITY_ID"),
                                (reason or "Excluded via QoE dashboard").strip(),
                            ],
                            rescore_now,
                        )
                    st.rerun()

        with col_list:
            st.markdown(f"**Currently excluded circuits ({n_excl})**")
            if not exclusions:
                st.caption("No circuits are currently excluded.")
            else:
                rescore_restore = st.checkbox(
                    "Rescore immediately on restore",
                    value=True,
                    key="qoe_restore_rescore",
                )
                for idx, ex in enumerate(exclusions):
                    c1, c2 = st.columns([4.2, 1.0])
                    code = str(ex.get("ENTITY_ID") or "").split(":")[-1]
                    c1.markdown(
                        f"**{code}** · `{ex.get('LINK_ID_NORM')}`  \n"
                        f"<small style='opacity:0.75'>{ex.get('REASON') or 'No reason'} "
                        f"· by {ex.get('EXCLUDED_BY') or 'user'}</small>",
                        unsafe_allow_html=True,
                    )
                    if c2.button("Restore", key=f"qoe_restore_{idx}"):
                        with st.spinner("Restoring circuit" + (" and rescoring..." if rescore_restore else "...")):
                            _apply_exclusion_action(
                                session,
                                RESTORE_EXCLUSION_SQL,
                                [ex["EDGE_ID"], ex["LINK_ID_NORM"]],
                                rescore_restore,
                            )
                        st.rerun()


_AI_VERDICT_LABELS = {
    "TRUE_POSITIVE_OUTAGE": "ACTIONABLE INCIDENT · OUTAGE",
    "TRUE_POSITIVE_DEGRADATION": "ACTIONABLE INCIDENT · DEGRADATION",
    "NEEDS_HUMAN_REVIEW": "NEEDS REVIEW",
    "FALSE_POSITIVE_TELEMETRY": "AUTO-SUPPRESSED · TELEMETRY GAP",
    "FALSE_POSITIVE_MAINTENANCE": "AUTO-SUPPRESSED · MAINTENANCE",
    "FALSE_POSITIVE_TRANSIENT": "AUTO-SUPPRESSED · TRANSIENT",
    "FALSE_POSITIVE_BAU_ENVELOPE": "AUTO-SUPPRESSED · WITHIN BAU",
}


def _parse_utc_timestamp(value):
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    text = str(value).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def _format_entity_check_option(entity):
    eid = str(entity.get("ENTITY_ID") or "")
    code = eid.split(":")[-1]
    name = entity.get("DISPLAY_NAME") or ""
    score = entity.get("QOE_SCORE")
    band = entity.get("QOE_BAND") or "UNKNOWN"
    score_txt = f"{float(score):.1f} " if score is not None else ""
    return f"{code} ({name}) · {score_txt}{band}"


def _cooldown_remaining_minutes(verdict, now_utc=None, cooldown_minutes=10):
    if not verdict:
        return 0
    dt = _parse_utc_timestamp(verdict.get("CREATED_AT_UTC"))
    if dt is None:
        return 0
    now = now_utc or datetime.now(timezone.utc)
    remaining_s = cooldown_minutes * 60 - (now - dt).total_seconds()
    if remaining_s <= 0:
        return 0
    return max(1, int((remaining_s + 59) // 60))


def _format_last_verdict_caption(verdict, now_utc=None, cooldown_minutes=10):
    if not verdict:
        return None
    now = now_utc or datetime.now(timezone.utc)
    dt = _parse_utc_timestamp(verdict.get("CREATED_AT_UTC"))
    age_txt = "just now"
    if dt is not None:
        mins = max(0, int((now - dt).total_seconds() // 60))
        age_txt = f"{mins}m ago" if mins < 60 else f"{mins // 60}h ago"
    v_cls = str(verdict.get("VERDICT_CLASS") or "")
    label = _AI_VERDICT_LABELS.get(v_cls, v_cls or "CHECKED")
    conf = verdict.get("CONFIDENCE")
    pct_txt = f" ({round(float(conf) * 100)}%)" if conf is not None else ""
    rem_min = _cooldown_remaining_minutes(verdict, now_utc=now, cooldown_minutes=cooldown_minutes)
    cd_txt = f" · next check in {rem_min}m" if rem_min > 0 else ""
    return f"Last check {age_txt} · {label}{pct_txt}{cd_txt}"


def _is_verdict_in_cooldown(verdict, now_utc=None, cooldown_minutes=10):
    return _cooldown_remaining_minutes(verdict, now_utc=now_utc, cooldown_minutes=cooldown_minutes) > 0


def _format_ai_check_toast(result):
    res = result or {}
    if res.get("SKIPPED_BUDGET") or res.get("skipped_budget"):
        return "Hourly AI check limit reached"
    if res.get("FAILED") or res.get("failed"):
        return "AI check failed"
    if res.get("IN_FLIGHT") or res.get("in_flight") or res.get("SKIPPED_CLAIMED"):
        return "AI check already in progress"
    v_cls = res.get("VERDICT_CLASS") or res.get("verdict_class") or res.get("summary")
    label = _AI_VERDICT_LABELS.get(v_cls, v_cls or "AI check complete") if v_cls else "AI check complete"
    conf = res.get("CONFIDENCE") if res.get("CONFIDENCE") is not None else res.get("confidence")
    pct = f" ({round(float(conf) * 100)}%)" if conf is not None else ""
    return f"{label}{pct}"


def _parse_sp_check_result(rows):
    if not rows:
        return None
    first = rows[0]
    if isinstance(first, dict):
        raw_val = next(iter(first.values()), None)
    elif hasattr(first, "as_dict"):
        raw_val = next(iter(first.as_dict().values()), None)
    else:
        raw_val = first[0]
    if isinstance(raw_val, dict):
        return raw_val
    if isinstance(raw_val, str):
        try:
            parsed = json.loads(raw_val)
            return parsed if isinstance(parsed, dict) else {"summary": raw_val}
        except json.JSONDecodeError:
            return {"summary": raw_val}
    return None


def _run_ai_check_for_entity(session, entity_id):
    live_data = _load_live_data_module()
    rows = live_data.locked_session_sql(session, f"CALL {SRC}.SP_QOE_AI_CHECK_ENTITY(?)", params=[entity_id])
    live_data.clear_prefetched_controls(session)
    _fetch_latest_ai_verdict_watermark.clear()
    _load_cached_dashboard_payload.clear()
    _load_cached_dashboard_html.clear()
    _load_ai_check_controls_data.clear()
    return _parse_sp_check_result(rows)


@st.cache_data(ttl=120, show_spinner=False)
def _load_ai_check_controls_data(_nonce=0, verdict_watermark=""):
    live_data = _load_live_data_module()
    session = _get_snowpark_session()
    prefetched = live_data.pop_prefetched_controls(session, "ai")
    if prefetched is not None:
        return prefetched
    entities = live_data.locked_session_dicts(session, AI_CHECK_ENTITIES_SQL)
    verdicts = {}
    try:
        for row in live_data.locked_session_dicts(session, LATEST_AI_VERDICTS_SQL):
            eid = row.get("ENTITY_ID")
            if eid:
                verdicts[eid] = row
    except Exception:
        verdicts = {}
    return entities, verdicts


def render_ai_check_bar(verdict_wm=None):
    try:
        session = _get_snowpark_session()
        resolved_wm = (_fetch_latest_ai_verdict_watermark() if verdict_wm is None else verdict_wm) or ""
        entities, verdicts = _load_ai_check_controls_data(
            st.session_state.get("ai_check_nonce", 0),
            resolved_wm,
        )
    except Exception:
        return
    if not entities:
        return

    option_ids = [row["ENTITY_ID"] for row in entities if row.get("ENTITY_ID")]
    if not option_ids:
        return
    label_by_id = {row["ENTITY_ID"]: _format_entity_check_option(row) for row in entities if row.get("ENTITY_ID")}

    with st.expander("Run AI Check", expanded=False):
        col_pick, col_btn = st.columns([3, 1])
        with col_pick:
            eid = st.selectbox(
                "Entity",
                options=option_ids,
                format_func=lambda item_id: label_by_id.get(item_id, item_id),
                key="qoe_ai_check_pick",
                label_visibility="collapsed",
            )
        latest_v = verdicts.get(eid) if eid else None
        in_cooldown = _is_verdict_in_cooldown(latest_v)
        with col_btn:
            clicked = st.button(
                "Run AI Check",
                type="primary",
                disabled=(not eid or in_cooldown),
                key="qoe_ai_check_submit",
                use_container_width=True,
            )
        caption = _format_last_verdict_caption(latest_v)
        if caption:
            st.caption(caption)
        if clicked and eid:
            try:
                with st.spinner("Investigating…"):
                    result = _run_ai_check_for_entity(session, eid)
                st.session_state["ai_check_nonce"] = st.session_state.get("ai_check_nonce", 0) + 1
                st.session_state["_latest_sre_banner"] = {
                    "entity_id": eid,
                    "message": _format_ai_check_toast(result),
                    "level": "error" if (result or {}).get("FAILED") or (result or {}).get("failed") else "info",
                }
                st.rerun()
            except Exception:
                st.session_state["_latest_sre_banner"] = {
                    "entity_id": eid,
                    "message": "AI check failed",
                    "level": "error",
                }
                st.error("AI check failed")


def main():
    st.set_page_config(page_title="Multi-Site Network QoE", layout="wide")
    st.markdown(FULL_VIEWPORT_CSS, unsafe_allow_html=True)
    latest_banner = st.session_state.get("_latest_sre_banner")
    if isinstance(latest_banner, dict) and latest_banner.get("message"):
        code = str(latest_banner.get("entity_id") or "").split(":")[-1]
        banner_msg = f"SRE Check ({code}): {latest_banner['message']}" if code else latest_banner["message"]
        banner_col, dismiss_col = st.columns([0.93, 0.07])
        with banner_col:
            if latest_banner.get("level") == "error":
                st.error(banner_msg)
            else:
                st.info(banner_msg)
        with dismiss_col:
            if st.button("Dismiss", key="dismiss_latest_sre_banner"):
                st.session_state.pop("_latest_sre_banner", None)
                st.rerun()
    try:
        frame_id = _fetch_latest_frame_id()
    except Exception:
        frame_id = None
    verdict_wm = _fetch_latest_ai_verdict_watermark()
    dashboard_slot = st.container()
    with dashboard_slot:
        render_dashboard(frame_id=frame_id, verdict_wm=verdict_wm)
    watch_new_frame()


if __name__ == "__main__":
    main()
