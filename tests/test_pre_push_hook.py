"""scripts/git_hooks/pre-push: commit 漏れ（未commit・未追跡の .py/.json）で push を止める。"""
import shutil
import subprocess
from pathlib import Path

import pytest

HOOK = Path(__file__).resolve().parent.parent / "scripts" / "git_hooks" / "pre-push"
SH = shutil.which("sh") or shutil.which("bash")
GIT = shutil.which("git")

pytestmark = pytest.mark.skipif(not (SH and GIT), reason="sh/git が無い")


def _git(repo, *args):
    subprocess.run([GIT, *args], cwd=repo, check=True, capture_output=True)


@pytest.fixture
def repo(tmp_path):
    _git(tmp_path, "init", "-q")
    _git(tmp_path, "config", "user.email", "t@example.invalid")
    _git(tmp_path, "config", "user.name", "t")
    (tmp_path / "common").mkdir()
    (tmp_path / "common" / "a.py").write_text("x = 1\n")
    (tmp_path / "README.md").write_text("r\n")
    _git(tmp_path, "add", ".")
    _git(tmp_path, "commit", "-q", "-m", "init")
    return tmp_path


def _run(repo):
    return subprocess.run([SH, str(HOOK)], cwd=repo, capture_output=True, text=True)


def test_clean_passes(repo):
    assert _run(repo).returncode == 0


def test_modified_tracked_py_blocks(repo):
    (repo / "common" / "a.py").write_text("x = 2\n")
    r = _run(repo)
    assert r.returncode == 1 and "common/a.py" in r.stderr


def test_untracked_json_in_config_blocks(repo):
    (repo / "config").mkdir()
    (repo / "config" / "new.json").write_text("{}\n")
    r = _run(repo)
    assert r.returncode == 1 and "config/new.json" in r.stderr


def test_untracked_py_in_src_and_tests_block(repo):
    (repo / "src").mkdir()
    (repo / "src" / "n.py").write_text("y = 1\n")
    assert _run(repo).returncode == 1


def test_other_dirs_and_extensions_do_not_block(repo):
    (repo / "README.md").write_text("changed\n")
    (repo / "docs").mkdir()
    (repo / "docs" / "x.json").write_text("{}\n")
    (repo / "common" / "note.txt").write_text("t\n")
    assert _run(repo).returncode == 0
