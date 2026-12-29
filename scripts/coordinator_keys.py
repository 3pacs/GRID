#!/usr/bin/env python3
"""Issue and check compute-coordinator keys without ever showing a secret.

Run on the coordinator host as the ``grid`` user (it owns the keyring and the
``.env``). Uses only the standard library and ``utils/coordinator_auth.py``.
Design and rollout: ``docs/security/compute-coordinator-auth.md``.

    coordinator_keys.py issue KEY_ID --roles worker --hosts 'h' 'h-w*' --env-file F
        New secret: added to the keyring, and written to F as the caller's two settings.
        A key that exists gets the new secret as a second one (rotation).
    coordinator_keys.py retire-old KEY_ID     drop every secret but the newest
    coordinator_keys.py revoke KEY_ID         remove the key
    coordinator_keys.py show                  key ids, roles and hosts (no secrets)
    coordinator_keys.py mode off|report|enforce --env-file F
    coordinator_keys.py report --env-file F   signed GET /auth/report, as a table

``mode`` changes the file only: restart ``grid-coordinator`` for it to count.
"""

from __future__ import annotations

import argparse
import json
import os
import secrets
import stat
import sys
import tempfile
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from utils import coordinator_auth as ca  # noqa: E402

DEFAULT_KEYRING = "/data/grid_v4/coordinator/keyring.json"


def owned_mode(path: Path) -> int | None:
    """The mode of an existing file this user owns, ``None`` when there is no file."""
    if not path.exists():
        return None
    info = path.stat()
    if info.st_uid != os.geteuid():
        raise SystemExit(f"{path} belongs to another user: run this as its owner")
    return stat.S_IMODE(info.st_mode)


def check_env_file(path: Path) -> None:
    """Stop before a secret goes into a file that every local user can open."""
    mode = owned_mode(path)
    if mode is not None and mode & 0o007:
        raise SystemExit(f"{path} is open to every user on this machine (mode {mode:04o}). "
                         f"Nothing was written. Close it first: chmod o-rwx {path.resolve()}")


def write_private(path: Path, text: str, mode: int = 0o600) -> None:
    """Replace ``path`` in one step, with ``mode`` from the first byte on."""
    path = path.resolve()
    if owned_mode(path) is None:
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd, temp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
        os.chmod(temp, mode)
        os.replace(temp, path)
    except BaseException:
        os.unlink(temp)
        raise


def set_env(path: Path, values: dict[str, str]) -> None:
    """Set ``values`` in an env file, leaving its mode and every other line as they are."""
    mode = owned_mode(path)
    lines = path.read_text(encoding="utf-8").splitlines() if path.exists() else []
    kept = [line for line in lines
            if line.strip().removeprefix("export ").split("=", 1)[0].strip() not in values]
    # A new file starts with an empty line, so appending it to another is safe.
    kept = kept or [""]
    write_private(path, "\n".join([*kept, *(f"{k}={v}" for k, v in values.items())]) + "\n",
                  mode=0o600 if mode is None else mode)


def get_env(path: Path, name: str) -> str:
    found = ""
    for line in path.read_text(encoding="utf-8").splitlines():
        key, _, value = line.strip().removeprefix("export ").partition("=")
        if key.strip() == name:
            found = value.strip().strip("'\"")
    return found


def load(path: Path) -> dict:
    data = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {"keys": []}
    ca.parse_keyring(data)
    return data


def save(path: Path, data: dict) -> None:
    ca.parse_keyring(data)  # never write a file the coordinator would refuse
    # Always 0600, also when an older file was wider.
    write_private(path, json.dumps(data, indent=2) + "\n")


def find(data: dict, key_id: str) -> dict:
    for entry in data["keys"]:
        if entry["key_id"] == key_id:
            return entry
    raise SystemExit(f"no key {key_id!r} in the keyring")


def issue(args: argparse.Namespace) -> None:
    check_env_file(args.env_file)
    data = load(args.keyring)
    secret = secrets.token_hex(32)
    entry = next((e for e in data["keys"] if e["key_id"] == args.key_id), None)
    if entry is None:
        entry = {"key_id": args.key_id, "roles": args.roles, "secrets": [secret]}
        if args.hosts:
            entry["hosts"] = args.hosts
        data["keys"].append(entry)
    else:
        if len(entry["secrets"]) > 1:
            raise SystemExit(f"{args.key_id} already has two secrets: run retire-old first")
        if set(entry["roles"]) != set(args.roles) or entry.get("hosts", []) != args.hosts:
            raise SystemExit(f"{args.key_id} exists with other roles or hosts: revoke it first")
        entry["secrets"].append(secret)
    save(args.keyring, data)
    set_env(args.env_file, {
        "COMPUTE_COORDINATOR_KEY_ID": args.key_id, "COMPUTE_COORDINATOR_SECRET": secret,
    })
    print(f"issued {args.key_id}; its settings are in {args.env_file}")


def retire_old(args: argparse.Namespace) -> None:
    data = load(args.keyring)
    entry = find(data, args.key_id)
    entry["secrets"] = entry["secrets"][-1:]
    save(args.keyring, data)
    print(f"{args.key_id} now has one secret")


def revoke(args: argparse.Namespace) -> None:
    data = load(args.keyring)
    data["keys"].remove(find(data, args.key_id))
    save(args.keyring, data)
    print(f"revoked {args.key_id}")


def show(args: argparse.Namespace) -> None:
    for entry in load(args.keyring)["keys"]:
        print(f"{entry['key_id']}: roles={','.join(entry['roles'])} "
              f"hosts={','.join(entry.get('hosts', [])) or '-'} secrets={len(entry['secrets'])}")


def set_mode(args: argparse.Namespace) -> None:
    if args.mode != ca.MODE_OFF and not load(args.keyring)["keys"]:
        raise SystemExit("the keyring is empty: issue the keys first")
    set_env(args.env_file, {
        "COMPUTE_COORDINATOR_AUTH_MODE": args.mode,
        "COMPUTE_COORDINATOR_KEYRING": str(args.keyring),
    })
    print(f"mode {args.mode} is set in {args.env_file}; restart grid-coordinator to apply it")


def report(args: argparse.Namespace) -> None:
    signer = ca.RequestSigner(
        get_env(args.env_file, "COMPUTE_COORDINATOR_KEY_ID"),
        get_env(args.env_file, "COMPUTE_COORDINATOR_SECRET"),
    )
    request = urllib.request.Request(
        args.coordinator.rstrip("/") + "/auth/report",
        headers=signer.headers("GET", "/auth/report", b""),
    )
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))  # local call
    with opener.open(request, timeout=10) as response:
        data = json.load(response)
    print(f"mode={data['mode']} counting since {data['since']} UTC (a restart clears the counts)")
    for row in sorted(data["entries"], key=lambda r: (r["outcome"] == "allowed", r["key_id"])):
        print(f"{row['outcome']:<13}{row['count']:>8}  {row['key_id']:<16}{row['source']:<18}"
              f"{row['method']} {row['route']}  {row['reason']}")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Compute coordinator keys (never prints a secret)")
    parser.add_argument("--keyring", type=Path, default=Path(DEFAULT_KEYRING))
    commands = parser.add_subparsers(dest="command", required=True)

    p = commands.add_parser("issue")
    p.add_argument("key_id")
    p.add_argument("--roles", nargs="+", choices=sorted(ca.ROLES), required=True)
    p.add_argument("--hosts", nargs="*", default=[])
    p.add_argument("--env-file", type=Path, required=True)
    p.set_defaults(run=issue)
    for name, run in (("retire-old", retire_old), ("revoke", revoke)):
        p = commands.add_parser(name)
        p.add_argument("key_id")
        p.set_defaults(run=run)
    commands.add_parser("show").set_defaults(run=show)
    p = commands.add_parser("mode")
    p.add_argument("mode", choices=ca.MODES)
    p.add_argument("--env-file", type=Path, required=True)
    p.set_defaults(run=set_mode)
    p = commands.add_parser("report")
    p.add_argument("--env-file", type=Path, required=True)
    p.add_argument("--coordinator", default="http://localhost:8100")
    p.set_defaults(run=report)

    args = parser.parse_args(argv)
    args.run(args)


if __name__ == "__main__":
    main()
