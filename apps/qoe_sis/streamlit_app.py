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
WATERMARK_POLL_SECONDS = 30
IFRAME_HEIGHT = 860
FULL_VIEWPORT_CSS = """
<style>
  .block-container, [data-testid="stMainBlockContainer"] {
    padding: 0.2rem 0.4rem 0.2rem !important;
    max-width: 100% !important;
  }
  header[data-testid="stHeader"] { display: none !important; }
  footer { display: none !important; }
  iframe[srcdoc], div[data-testid="stIFrame"] iframe, div[data-testid="stHtml"] iframe {
    height: calc(100vh - 16px) !important;
    min-height: 560px !important;
    width: 100% !important;
    border: 0 !important;
  }
</style>
"""
SRC = os.environ.get("QOE_SNOWFLAKE_SCHEMA_FQN", "HEALTH_OPS_DB.STG_OBSERVE")

LATEST_FRAME_SQL = f"""
SELECT FRAME_ID
FROM {SRC}.QOE_DASHBOARD_LIVE_FRAME
WHERE STATUS = 'PUBLISHED'
ORDER BY SOURCE_AS_OF_UTC DESC, PUBLISHED_AT_UTC DESC, FRAME_ID DESC
LIMIT 1
"""


def _with_ui_fetch_timestamp(data, fetched_at):
    if not isinstance(data, dict) or not isinstance(data.get("live"), dict):
        raise TypeError("dashboard data must include a live metadata object")
    if not isinstance(fetched_at, datetime) or fetched_at.tzinfo is None:
        raise ValueError("fetch timestamp must be timezone-aware")
    timestamp = fetched_at.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    return {**data, "live": {**data["live"], "last_ui_refresh_utc": timestamp}}


def render_html(data):
    template = (Path(__file__).parent / "qoe_exec.html").read_text(encoding="utf-8")
    if template.count(DATA_INCLUDE) != 1:
        raise ValueError("dashboard template must contain one live data include marker")
    payload = json.dumps(data, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    payload = payload.replace("&", "\\u0026").replace("<", "\\u003c").replace(">", "\\u003e")
    script = f"<script>window.QOE_DATA = {payload};</script>"
    return template.replace(DATA_INCLUDE, script, 1)


def _fetch_latest_frame_id():
    from snowflake.snowpark.context import get_active_session

    rows = get_active_session().sql(LATEST_FRAME_SQL).collect()
    return str(rows[0][0]) if rows and rows[0][0] is not None else None


@st.cache_data(max_entries=2, show_spinner=False)
def _load_cached_dashboard_html(frame_id, template_mtime=0):
    from snowflake.snowpark.context import get_active_session

    app_directory = str(Path(__file__).resolve().parent)
    if app_directory not in sys.path:
        sys.path.insert(0, app_directory)
    from live_data import build_dashboard_data

    data = _with_ui_fetch_timestamp(build_dashboard_data(get_active_session()), datetime.now(timezone.utc))
    return render_html(data)


def load_dashboard_data():
    from snowflake.snowpark.context import get_active_session

    app_directory = str(Path(__file__).resolve().parent)
    if app_directory not in sys.path:
        sys.path.insert(0, app_directory)
    from live_data import build_dashboard_data

    return _with_ui_fetch_timestamp(build_dashboard_data(get_active_session()), datetime.now(timezone.utc))


@st.fragment(run_every=WATERMARK_POLL_SECONDS)
def watch_new_frame():
    """Lightweight 1-row watermark poll (hits Snowflake Result Cache when unchanged).
    Triggers a full app rerun immediately when QOE_SCORE_HOT_5M publishes a new FRAME_ID.
    """
    try:
        latest_frame_id = _fetch_latest_frame_id()
    except Exception:
        return
    rendered_frame_id = st.session_state.get("rendered_frame_id")
    if latest_frame_id and rendered_frame_id and latest_frame_id != rendered_frame_id:
        st.session_state["rendered_frame_id"] = latest_frame_id
        st.rerun(scope="app")


def render_dashboard():
    try:
        frame_id = _fetch_latest_frame_id()
        st.session_state["rendered_frame_id"] = frame_id
        tpl_mtime = (Path(__file__).parent / "qoe_exec.html").stat().st_mtime_ns
        html = _load_cached_dashboard_html(frame_id, tpl_mtime)
    except Exception:
        st.error("The warehouse refresh failed. No fixture or previous snapshot is being shown.")
        return
    components.html(html, height=IFRAME_HEIGHT, scrolling=True, tab_index=0)


def main():
    st.set_page_config(page_title="QoE · Campus and Standalone Facilities", layout="wide")
    st.markdown(FULL_VIEWPORT_CSS, unsafe_allow_html=True)
    render_dashboard()
    watch_new_frame()


if __name__ == "__main__":
    main()
