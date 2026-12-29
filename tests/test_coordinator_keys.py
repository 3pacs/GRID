"""``scripts/coordinator_keys.py``: keys work, files stay private, no secret is printed."""

from __future__ import annotations

import json
import stat
from pathlib import Path

import pytest

from scripts import coordinator_keys as ck
from utils import coordinator_auth as ca

SECRET = "COMPUTE_COORDINATOR_SECRET"


@pytest.fixture
def files(tmp_path) -> tuple[Path, Path]:
    env = tmp_path / ".env"
    env.write_text("DB_PASSWORD=keep-me\nCOMPUTE_COORDINATOR_AUTH_MODE=off\nLOG_LEVEL=INFO")
    env.chmod(0o640)
    return tmp_path / "keys" / "keyring.json", env


def run(keyring: Path, *args: str) -> None:
    ck.main(["--keyring", str(keyring), *args])


def issue(keyring: Path, env: Path, key_id: str = "box") -> str:
    run(keyring, "issue", key_id, "--roles", "worker", "producer", "--hosts", key_id, f"{key_id}-w*",
        "--env-file", str(env))
    return ck.get_env(env, SECRET)


def verifies(keyring: Path, key_id: str, secret: str) -> bool:
    verifier = ca.Verifier(ca.KeyringFile(keyring).load, allowed_networks=ca.parse_networks("127.0.0.0/8"))
    headers = ca.RequestSigner(key_id, secret).headers("GET", "/stats", b"")
    return verifier.verify("GET", ("GET", "/stats"), "/stats", b"", headers, "127.0.0.1").ok


def test_an_issued_key_signs_and_nothing_prints_it(files, capsys) -> None:
    keyring, env = files
    secret = issue(keyring, env)
    run(keyring, "show")
    run(keyring, "mode", "report", "--env-file", str(env))
    assert verifies(keyring, "box", secret)
    assert secret not in capsys.readouterr().out
    assert stat.S_IMODE(keyring.stat().st_mode) == 0o600
    assert stat.S_IMODE(keyring.parent.stat().st_mode) == 0o700


def test_other_env_lines_and_the_file_mode_are_kept(files) -> None:
    keyring, env = files
    issue(keyring, env)
    run(keyring, "mode", "enforce", "--env-file", str(env))
    lines = env.read_text().splitlines()
    assert lines[:2] == ["DB_PASSWORD=keep-me", "LOG_LEVEL=INFO"]
    assert lines.count("COMPUTE_COORDINATOR_AUTH_MODE=enforce") == 1
    assert "COMPUTE_COORDINATOR_AUTH_MODE=off" not in lines
    assert ck.get_env(env, "COMPUTE_COORDINATOR_KEYRING") == str(keyring)
    assert stat.S_IMODE(env.stat().st_mode) == 0o640


def test_a_new_env_file_is_private_and_safe_to_append(files, tmp_path) -> None:
    keyring, _ = files
    out = tmp_path / "box.env"
    issue(keyring, out)
    assert out.read_text().startswith("\n")
    assert stat.S_IMODE(out.stat().st_mode) == 0o600


def test_rotation_keeps_both_until_the_old_one_is_retired(files) -> None:
    keyring, env = files
    old = issue(keyring, env)
    new = issue(keyring, env)
    assert old != new and verifies(keyring, "box", old) and verifies(keyring, "box", new)
    with pytest.raises(SystemExit):
        issue(keyring, env)
    run(keyring, "retire-old", "box")
    assert verifies(keyring, "box", new) and not verifies(keyring, "box", old)
    run(keyring, "revoke", "box")
    assert not verifies(keyring, "box", new)


def test_sign_in_is_not_turned_on_with_an_empty_keyring(files) -> None:
    keyring, env = files
    with pytest.raises(SystemExit):
        run(keyring, "mode", "report", "--env-file", str(env))
    assert ck.get_env(env, "COMPUTE_COORDINATOR_AUTH_MODE") == "off"
    run(keyring, "mode", "off", "--env-file", str(env))  # turning it off always works


def test_a_worker_key_without_hosts_is_refused_and_nothing_is_written(files) -> None:
    keyring, env = files
    before = env.read_text()
    with pytest.raises(ca.KeyringError):
        run(keyring, "issue", "box", "--roles", "worker", "--env-file", str(env))
    assert not keyring.exists() and env.read_text() == before


def test_a_broken_keyring_is_left_alone(files) -> None:
    keyring, env = files
    keyring.parent.mkdir()
    keyring.write_text(json.dumps({"keys": "oops"}))
    with pytest.raises(ca.KeyringError):
        issue(keyring, env)
    assert json.loads(keyring.read_text()) == {"keys": "oops"}


def test_an_existing_keyring_is_closed_to_other_users(files) -> None:
    keyring, env = files
    keyring.parent.mkdir()
    keyring.write_text('{"keys": []}')
    keyring.chmod(0o644)
    issue(keyring, env)
    assert stat.S_IMODE(keyring.stat().st_mode) == 0o600


@pytest.mark.parametrize("mode", [0o644, 0o604, 0o602, 0o601])
def test_no_secret_goes_into_an_env_file_open_to_everyone(files, mode: int) -> None:
    keyring, env = files
    env.chmod(mode)
    before = env.read_text()
    with pytest.raises(SystemExit, match="Nothing was written"):
        issue(keyring, env)
    assert env.read_text() == before
    assert not keyring.exists()


def test_sign_in_can_be_turned_off_whatever_the_env_files_mode(files) -> None:
    keyring, env = files
    env.chmod(0o644)
    run(keyring, "mode", "off", "--env-file", str(env))
    assert stat.S_IMODE(env.stat().st_mode) == 0o644
