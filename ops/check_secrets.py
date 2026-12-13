"""Audit Git's index without printing credentials or verifying them over the network."""

import argparse
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

from cryptography.fernet import Fernet


def git(root, *arguments, input=None, check=True):
    return subprocess.run(
        ["git", *arguments], cwd=root, input=input, capture_output=True, check=check
    )


def known_runtime_secrets(root):
    values = set()

    def remember(value):
        if isinstance(value, str):
            value = value.encode()
        if isinstance(value, bytes) and len(value) >= 8:
            values.add(value)

    state = root / ".fedifollow"
    key = state / "key"
    database = state / "state.sqlite3"
    if key.exists():
        remember(key.read_bytes().strip())
    if database.exists():
        cipher = Fernet(key.read_bytes())
        connection = sqlite3.connect(database.as_uri() + "?mode=ro", uri=True, timeout=5)
        try:
            for encrypted_app, encrypted_token in connection.execute(
                "SELECT app,app_token FROM nodes"
            ):
                if encrypted_app:
                    remember(encrypted_app)
                    app = json.loads(cipher.decrypt(encrypted_app.encode()))
                    remember(app.get("client_id"))
                    remember(app.get("client_secret"))
                if encrypted_token:
                    remember(encrypted_token)
                    remember(json.loads(cipher.decrypt(encrypted_token.encode())))
            for row in connection.execute("SELECT password,token FROM accounts"):
                for encrypted in row:
                    if encrypted:
                        remember(encrypted)
                        remember(json.loads(cipher.decrypt(encrypted.encode())))
        finally:
            connection.close()
    deployment = root / "deploy"
    for path in [*deployment.glob("*.env"), *deployment.glob(".env*")]:
        if not path.is_file():
            continue
        for line in path.read_text().splitlines():
            name, separator, value = line.partition("=")
            if separator and re.search(r"PASSWORD|SECRET|TOKEN|(?:^|_)KEY|(?:^|_)PASS$", name):
                remember(value)
                remember(value.strip().strip("\"'"))
    return values


def check_repository(root, working_tree=False):
    entries = []
    if working_tree:
        paths = git(root, "ls-files", "--cached", "--others", "--exclude-standard", "-z").stdout
        entries = [(os.fsdecode(path), None) for path in sorted(set(paths.split(b"\0"))) if path]
    else:
        for entry in git(root, "ls-files", "--stage", "-z").stdout.split(b"\0"):
            if not entry:
                continue
            header, raw_path = entry.split(b"\t", 1)
            mode, oid, stage = header.split()
            if stage != b"0":
                raise ValueError("Resolve merge conflicts before auditing the index")
            if mode == b"160000":
                raise ValueError("Submodules require a separate credential audit")
            entries.append((os.fsdecode(raw_path), oid.decode()))
    if not entries:
        print("Secret audit: Git index is empty.")
        return 0

    filenames = b"\0".join(os.fsencode(path) for path, _ in entries) + b"\0"
    ignored = git(root, "check-ignore", "--no-index", "-z", "--stdin", input=filenames, check=False)
    if ignored.returncode not in (0, 1):
        raise ValueError("Could not check staged paths against Git ignore rules")
    forbidden = [os.fsdecode(path) for path in ignored.stdout.split(b"\0") if path]
    if forbidden:
        print("Secret audit blocked: ignored/private paths are present in Git's index:")
        for path in forbidden:
            print(f"  {path}")
        return 1

    detector = shutil.which("detect-secrets")
    if not detector:
        raise ValueError("Install the development dependencies with uv sync --dev --locked")
    known = known_runtime_secrets(root)
    findings = []
    temporary_root = "/tmp/opencode" if Path("/tmp/opencode").is_dir() else None
    with tempfile.TemporaryDirectory(
        prefix="fedifollow-index-audit-", dir=temporary_root
    ) as temporary:
        snapshot = Path(temporary)
        for path, oid in entries:
            if oid is not None:
                content = git(root, "cat-file", "blob", oid).stdout
            elif (root / path).is_symlink():
                content = os.fsencode(os.readlink(root / path))
            else:
                content = (root / path).read_bytes()
            if any(secret in content for secret in known):
                findings.append(f"{path}: matches a live local credential or encryption key")
            if content.startswith(b"SQLite format 3\0"):
                findings.append(f"{path}: SQLite runtime database")
            destination = snapshot / path
            destination.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            destination.write_bytes(content)
            destination.chmod(0o600)
        scan = subprocess.run(
            [detector, "scan", "--all-files", "--no-verify", "."],
            cwd=snapshot,
            capture_output=True,
            text=True,
            check=False,
        )
        if scan.returncode:
            raise ValueError("Credential pattern scanner did not complete")
        for path, results in json.loads(scan.stdout).get("results", {}).items():
            for result in results:
                findings.append(f"{path}:{result['line_number']}: {result['type']}")
    if findings:
        print("Secret audit blocked (credential values are redacted):")
        for finding in sorted(set(findings)):
            print(f"  {finding}")
        return 1
    scope = "working-tree" if working_tree else "indexed"
    print(f"Secret audit passed: {len(entries)} {scope} files; no credential findings.")
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--working-tree", action="store_true", help="Audit tracked/unignored files before staging"
    )
    args = parser.parse_args()
    try:
        root = Path(git(None, "rev-parse", "--show-toplevel").stdout.decode().strip())
        return check_repository(root, working_tree=args.working_tree)
    except Exception as error:  # noqa: BLE001 - redact all credential-bearing failures
        # Errors may originate in credential parsing; don't echo their values.
        print(
            f"Secret audit could not complete ({type(error).__name__}); commit blocked.",
            file=sys.stderr,
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
