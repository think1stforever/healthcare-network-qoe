import importlib.util
import json
import re
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlparse
from urllib.request import url2pathname

import pytest

DEPLOY_PATH = Path(__file__).parents[2] / "notebooks" / "deploy_notebook.py"
SHA = "a" * 40


@pytest.fixture
def deployer():
    spec = importlib.util.spec_from_file_location("marker_deployer", DEPLOY_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def repo(tmp_path):
    (tmp_path / "notebooks").mkdir()
    (tmp_path / "notebooks" / "observe_ingest.py").write_text("def main():\n    return 0\n")
    package = tmp_path / "observe_ingest"
    (package / "routes").mkdir(parents=True)
    (package / "__init__.py").write_text("")
    (package / "routes" / "test.json").write_text('{"route":"test"}')
    opal_dir = package / "routes" / "opal"
    opal_dir.mkdir()
    (opal_dir / "test.opal").write_text("filter true\n")
    return tmp_path


@pytest.fixture
def fake_git(deployer, monkeypatch):
    calls = []
    state = {"dirty": "", "sha": SHA}

    def check_output(command, **kwargs):
        calls.append(command)
        return state["sha"] + "\n" if "rev-parse" in command else state["dirty"]

    monkeypatch.setattr(deployer, "subprocess", SimpleNamespace(check_output=check_output), raising=False)
    return state, calls


class Cursor:
    def __init__(self, deployer, *, existing=True, live=True, fail=None, corrupt=None, missing=False):
        self.module = deployer
        self.existing = existing
        self.live = live
        self.fail = fail
        self.corrupt = corrupt
        self.missing = missing
        self.calls = []
        self.uploads = {}
        self.closed = False
        self.comment = json.dumps({"build_sha": "b" * 40, "run_id_param": True})
        self.description = []

    def execute(self, sql):
        self.calls.append(sql)
        if self.fail and self.fail in sql:
            raise RuntimeError("injected failure")
        if "SET COMMENT=" in sql:
            self.comment = sql.split("SET COMMENT=", 1)[1][1:-1].replace("''", "'")
        if sql.startswith("PUT "):
            source_uri, destination = re.findall("'([^']*)'", sql)[:2]
            source = Path(url2pathname(urlparse(source_uri).path))
            self.uploads[destination + source.name] = source.read_bytes()
        if sql.startswith("GET "):
            remote, target_uri = re.findall("'([^']*)'", sql)[:2]
            destination = Path(url2pathname(urlparse(target_uri).path))
            if not self.missing:
                content = self.uploads[remote]
                if self.corrupt and self.corrupt in remote:
                    content += b"corrupt"
                (destination / remote.rsplit("/", 1)[1]).write_bytes(content)
        if sql.startswith("DESCRIBE NOTEBOOK"):
            self.description = [(key,) for key in self.properties()]

    def properties(self):
        m = self.module
        return {
            "live_version_location_uri": m.NOTEBOOK_REMOTE if self.live else None,
            "query_warehouse": m.WAREHOUSE,
            "code_warehouse": m.WAREHOUSE,
            "runtime_name": "SYSTEM$WAREHOUSE_RUNTIME",
            "main_file": f"{m.NOTEBOOK_NAME}.ipynb",
            "external_access_integrations": m.EXTERNAL_ACCESS_INTEGRATION,
            "external_access_secrets": "cred",
        }

    def fetchall(self):
        return [("existing",)] if self.existing else []

    def fetchone(self):
        return tuple(self.properties().values())

    def close(self):
        self.closed = True


def connection(cursor):
    return SimpleNamespace(cursor=lambda: cursor)


@pytest.mark.parametrize(("existing", "live"), [(True, True), (True, False), (False, False)])
def test_marker_is_last_after_all_uploads_readbacks_and_configuration(deployer, repo, fake_git, existing, live):
    cursor = Cursor(deployer, existing=existing, live=live)
    deployer.deploy(connection(cursor), repo)
    assert json.loads(cursor.comment) == {"build_sha": SHA, "run_id_param": True}
    assert "SET COMMENT=" in cursor.calls[-1]
    clear = cursor.calls.index(f"ALTER NOTEBOOK {deployer.NOTEBOOK_FQN} SET COMMENT=''" )
    assert clear < next(i for i, sql in enumerate(cursor.calls) if sql.startswith("PUT "))
    assert sum(sql.startswith("GET ") for sql in cursor.calls) == 4
    assert len(cursor.uploads) == 4
    ipynb = json.loads(cursor.uploads[deployer.NOTEBOOK_REMOTE + deployer.NOTEBOOK_NAME + ".ipynb"])
    assert "return 0" in "".join(ipynb["cells"][0]["source"])
    assert cursor.closed
    assert fake_git[1][0][:3] == ["git", "-C", str(repo)]
    assert not any("EXECUTE NOTEBOOK" in sql for sql in cursor.calls)


@pytest.mark.parametrize("failure", ["PUT ", "GET ", "SECRETS=", "DESCRIBE NOTEBOOK"])
def test_failed_redeploy_clears_stale_marker(deployer, repo, fake_git, failure):
    cursor = Cursor(deployer, fail=failure)
    with pytest.raises(RuntimeError):
        deployer.deploy(connection(cursor), repo)
    assert cursor.comment == ""
    assert cursor.closed


@pytest.mark.parametrize("filename", ["OBSERVE_INGEST_QOE.ipynb", "__init__.py", "test.json", "test.opal"])
def test_readback_sha256_mismatch_refuses_marker(deployer, repo, fake_git, filename):
    cursor = Cursor(deployer, corrupt=filename)
    with pytest.raises(RuntimeError, match="SHA256"):
        deployer.deploy(connection(cursor), repo)
    assert cursor.comment == ""
    assert cursor.closed


def test_missing_readback_refuses_marker(deployer, repo, fake_git):
    cursor = Cursor(deployer, missing=True)
    with pytest.raises((RuntimeError, FileNotFoundError)):
        deployer.deploy(connection(cursor), repo)
    assert cursor.comment == ""


@pytest.mark.parametrize("dirty", [" M notebooks/observe_ingest.py\n", " M observe_ingest/pipeline.py\n",
                                    "?? observe_ingest/untracked.py\n"])
def test_dirty_source_refused_before_remote_access(deployer, repo, fake_git, dirty):
    fake_git[0]["dirty"] = dirty
    cursor = Cursor(deployer)
    with pytest.raises(RuntimeError, match="clean"):
        deployer.deploy(connection(cursor), repo)
    assert cursor.calls == []
    status = next(command for command in fake_git[1] if "status" in command)
    assert "notebooks" in status and "observe_ingest" in status
    assert "--untracked-files=all" in status


@pytest.mark.parametrize("sha", ["", "not-a-sha", "a" * 39])
def test_invalid_git_sha_refused_before_remote_access(deployer, repo, fake_git, sha):
    fake_git[0]["sha"] = sha
    cursor = Cursor(deployer)
    with pytest.raises(RuntimeError, match="SHA"):
        deployer.deploy(connection(cursor), repo)
    assert cursor.calls == []


def test_source_changed_during_deploy_refuses_marker(deployer, repo, fake_git):
    cursor = Cursor(deployer)
    execute = cursor.execute

    def mutate(sql):
        execute(sql)
        if "SECRETS=" in sql:
            fake_git[0]["dirty"] = " M notebooks/observe_ingest.py\n"

    cursor.execute = mutate
    with pytest.raises(RuntimeError, match="clean"):
        deployer.deploy(connection(cursor), repo)
    assert cursor.comment == ""


def test_commit_changed_during_deploy_refuses_marker(deployer, repo, fake_git):
    cursor = Cursor(deployer)
    execute = cursor.execute

    def mutate(sql):
        execute(sql)
        if "SECRETS=" in sql:
            fake_git[0]["sha"] = "b" * 40

    cursor.execute = mutate
    with pytest.raises(RuntimeError, match="changed"):
        deployer.deploy(connection(cursor), repo)
    assert cursor.comment == ""


def test_ignored_untracked_package_file_refused_before_remote_access(deployer, repo, fake_git, monkeypatch):
    original = deployer.subprocess.check_output

    def check_output(command, **kwargs):
        if "ls-files" in command:
            assert "--error-unmatch" in command
            assert "observe_ingest/routes/test.json" in command
            raise RuntimeError("source must be tracked")
        return original(command, **kwargs)

    monkeypatch.setattr(deployer.subprocess, "check_output", check_output)
    cursor = Cursor(deployer)
    with pytest.raises(RuntimeError, match="tracked"):
        deployer.deploy(connection(cursor), repo)
    assert cursor.calls == []


def test_live_version_failure_leaves_marker_empty(deployer, repo, fake_git):
    cursor = Cursor(deployer, live=False, fail="ADD LIVE VERSION")
    with pytest.raises(RuntimeError):
        deployer.deploy(connection(cursor), repo)
    assert cursor.comment == ""
    assert not any(sql.startswith("PUT ") for sql in cursor.calls)
    assert cursor.closed


def test_marker_clear_failure_prevents_uploads(deployer, repo, fake_git):
    cursor = Cursor(deployer, fail="SET COMMENT=''")
    with pytest.raises(RuntimeError):
        deployer.deploy(connection(cursor), repo)
    assert not any(sql.startswith("PUT ") for sql in cursor.calls)
    assert cursor.closed
