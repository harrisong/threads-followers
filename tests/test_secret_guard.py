import importlib.util
import subprocess
from pathlib import Path

import pytest
from cryptography.fernet import Fernet


@pytest.fixture
def audit():
    specification = importlib.util.spec_from_file_location(
        "check_secrets", Path(__file__).parents[1] / "ops" / "check_secrets.py"
    )
    module = importlib.util.module_from_spec(specification)
    specification.loader.exec_module(module)
    return module.check_repository


@pytest.fixture
def repository(tmp_path):
    root = tmp_path / "repository"
    root.mkdir()
    subprocess.run(["git", "init", "-q", str(root)], check=True)
    (root / ".gitignore").write_text(".fedifollow/\n*.env\n")
    return root


def stage(root, *paths):
    subprocess.run(["git", "add", *paths], cwd=root, check=True)


def test_index_scan_detects_staged_secret_even_when_working_copy_is_clean(
    repository, audit, capsys
):
    state = repository / ".fedifollow"
    state.mkdir()
    key = Fernet.generate_key()
    (state / "key").write_bytes(key)
    (repository / "settings.txt").write_bytes(b'VALUE="' + key + b'" # pragma: allowlist secret\n')
    stage(repository, "settings.txt")
    (repository / "settings.txt").write_text("Clean working copy\n")
    assert audit(repository) == 1
    output = capsys.readouterr().out
    assert "settings.txt" in output and "live local credential" in output
    assert key.decode() not in output


def test_forced_private_path_is_rejected_before_content_scanning(repository, audit, capsys):
    (repository / "production.env").write_text("An ignored runtime file\n")
    stage(repository, "-f", "production.env")
    assert audit(repository) == 1
    assert "production.env" in capsys.readouterr().out


def test_clean_index_passes_without_scanning_unstaged_runtime_values(repository, audit, capsys):
    (repository / "README.md").write_text("Source documentation\n")
    stage(repository, "README.md")
    state = repository / ".fedifollow"
    state.mkdir()
    key = Fernet.generate_key()
    (state / "key").write_bytes(key)
    (repository / "README.md").write_bytes(key)
    assert audit(repository) == 0
    assert "no credential findings" in capsys.readouterr().out


def test_pre_stage_scan_detects_runtime_key_without_writing_git_objects(repository, audit, capsys):
    state = repository / ".fedifollow"
    state.mkdir()
    key = Fernet.generate_key()
    (state / "key").write_bytes(key)
    (repository / "copy.txt").write_bytes(key)
    assert audit(repository, working_tree=True) == 1
    assert key.decode() not in capsys.readouterr().out
    result = subprocess.run(["git", "ls-files"], cwd=repository, capture_output=True, check=True)
    assert result.stdout == b""
