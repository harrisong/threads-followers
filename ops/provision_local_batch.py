"""Resumable local-administrator provisioning with paced REST follow jobs."""

import argparse
import base64
import json
import re
import subprocess
from pathlib import Path
from urllib.parse import urlparse

from fedifollow.client import SCOPES, Client
from fedifollow.store import Store, target_handle


def plan_batch(store, name, config):
    existing = store.rows("SELECT * FROM batches WHERE name=?", (name,))
    if existing:
        if json.loads(existing[0]["config"]) != config:
            raise ValueError("Batch name already exists with different parameters")
        return json.loads(existing[0]["account_ids"])
    return store.create_accounts(
        [config["node"]],
        config["count"],
        config["prefix"],
        config["email_template"],
        batch={"name": name, "config": config},
    )


def schedule_account(store, account_id, target_id):
    with store.transaction():
        store.enqueue("verify", account_id)
        store.enqueue("follow", account_id, target_id)
    job = store.one("SELECT * FROM jobs WHERE kind='register' AND account=?", (account_id,))
    if job["state"] != "done":
        store.finish(
            job, "done", "Provisioned by local administrator; email confirmed and account approved"
        )


def apply_receipts(store, accounts, target_id, output):
    expected = {account["id"]: account for account in accounts}
    completed = set()
    errors = {}
    for line in output.splitlines():
        if not line.startswith("FEDIFOLLOW_RESULT "):
            continue
        result = json.loads(line.removeprefix("FEDIFOLLOW_RESULT "))
        account_id = result.get("registry_id")
        if account_id not in expected or account_id in completed:
            raise ValueError("Unexpected account in provisioning response")
        account = expected[account_id]
        if (
            result.get("error_class")
            or not result.get("access_token")
            or result.get("username") != account["username"]
            or result.get("email") != account["email"]
            or result.get("confirmed") is not True
            or result.get("approved") is not True
        ):
            errors[account_id] = result.get("error_class", "Invalid provisioning receipt")
            continue
        with store.transaction():
            store.db.execute(
                "UPDATE accounts SET token=?,status='awaiting_verification',registration_started=0 WHERE id=?",
                (store.seal(result["access_token"]), account_id),
            )
            store.enqueue("verify", account_id)
            store.enqueue("follow", account_id, target_id)
        schedule_account(store, account_id, target_id)
        completed.add(account_id)
    missing = set(expected) - completed
    for account_id in missing:
        store.db.execute("UPDATE accounts SET status='needs_review' WHERE id=?", (account_id,))
        job = store.one("SELECT * FROM jobs WHERE kind='register' AND account=?", (account_id,))
        reason = errors.get(account_id, "Missing provisioning receipt")
        store.finish(
            job,
            "needs_review",
            f"Local provisioning needs reconciliation ({reason}); resume the same named batch",
        )
    if missing or errors:
        raise ValueError(
            f"Provisioning incomplete for account IDs {sorted(missing)} ({errors}); resume this batch"
        )
    return len(completed)


def provision_chunk(store, node, app, accounts, target_id):
    payload = {
        "client_id": app["client_id"],
        "scopes": SCOPES,
        "accounts": [
            {
                "registry_id": account["id"],
                "username": account["username"],
                "email": account["email"],
                "password": store.unseal(account["password"]),
            }
            for account in accounts
        ],
    }
    encoded = base64.b64encode(json.dumps(payload).encode()).decode()
    script = (
        "require 'base64'\nrequire 'json'\n"
        f"FEDIFOLLOW_INPUT = JSON.parse(Base64.strict_decode64('{encoded}'))\n"
        + Path(__file__).with_suffix(".rb").read_text()
    )
    # The script and credentials are sent over stdin; stdout is captured and its
    # tokens are encrypted into the registry rather than emitted to the terminal.
    result = subprocess.run(
        [
            "docker",
            "compose",
            "-f",
            node["compose_file"],
            "exec",
            "-T",
            node["service"],
            "bundle",
            "exec",
            "rails",
            "runner",
            "-",
        ],
        input=script,
        capture_output=True,
        text=True,
        check=False,
        timeout=180,
    )
    count = apply_receipts(store, accounts, target_id, result.stdout)
    if result.returncode:
        raise ValueError("Provisioning process failed; completed receipts were saved")
    return count


def run(store, args):
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,80}", args.batch) or not 1 <= args.chunk_size <= 100:
        raise ValueError("Use a short batch identifier and a chunk size between 1 and 100")
    node = store.node(args.node)
    if not node["compose_file"] or not node["service"]:
        raise ValueError(
            "Administrative provisioning requires a generated, operator-owned local node"
        )
    target = target_handle(args.target)
    config = {
        "node": args.node,
        "count": args.count,
        "prefix": args.prefix,
        "target": target,
        "email_template": args.email_template or "{username}@" + urlparse(node["url"]).hostname,
    }
    client = Client(store, node)
    try:
        app = client.ensure_app()
        store.add_targets([target])
        target_id = store.one("SELECT id FROM targets WHERE handle=?", (target,))["id"]
        ids = plan_batch(store, args.batch, config)
        pending = []
        for account_id in ids:
            account = store.account(account_id)
            if account["token"]:
                schedule_account(store, account_id, target_id)
                continue
            pending.append(account)
            with store.transaction():
                store.db.execute(
                    "UPDATE accounts SET status='provisioning',registration_started=1 WHERE id=?",
                    (account_id,),
                )
                store.db.execute(
                    "UPDATE jobs SET state='paused',message='Local administrative provisioning in progress' "
                    "WHERE kind='register' AND account=?",
                    (account_id,),
                )
        finished = len(ids) - len(pending)
        print(
            json.dumps(
                {"batch": args.batch, "account_count": len(ids), "already_provisioned": finished}
            ),
            flush=True,
        )
        # Validate one real account before provisioning the rest of a new batch.
        chunks = [pending[:1]] if pending else []
        chunks += [
            pending[index : index + args.chunk_size]
            for index in range(1, len(pending), args.chunk_size)
        ]
        for index, chunk in enumerate(chunks):
            finished += provision_chunk(store, node, app, chunk, target_id)
            if index == 0:
                account = store.account(chunk[0]["id"])
                profile = client.request(
                    "GET",
                    "/api/v1/accounts/verify_credentials",
                    token=store.unseal(account["token"]),
                )
                if profile.get("username") != account["username"] or not profile.get("bot"):
                    raise ValueError(
                        "Pilot account did not verify as the expected automated account"
                    )
            print(
                json.dumps({"provisioned": finished, "total": len(ids), "target": target}),
                flush=True,
            )
        print(
            json.dumps(
                {
                    "batch": args.batch,
                    "provisioned": finished,
                    "new_account_ids": [ids[0], ids[-1]],
                    "follow_jobs_queued": len(ids),
                }
            ),
            flush=True,
        )
    finally:
        client.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", default=".fedifollow")
    parser.add_argument(
        "--batch", required=True, help="Same batch name resumes without creating extra accounts"
    )
    parser.add_argument("--node", default="node1")
    parser.add_argument("--count", required=True, type=int)
    parser.add_argument("--prefix", default="reader")
    parser.add_argument("--target", required=True)
    parser.add_argument("--email-template")
    parser.add_argument("--chunk-size", type=int, default=25)
    args = parser.parse_args()
    was_running = (
        subprocess.run(
            ["systemctl", "--user", "is-active", "--quiet", "fedifollow-worker"], check=False
        ).returncode
        == 0
    )
    if was_running:
        subprocess.run(["systemctl", "--user", "stop", "fedifollow-worker"], check=True)
    store = None
    try:
        store = Store(args.state)
        with store.worker_lock():
            run(store, args)
    finally:
        if store:
            store.close()
        if was_running:
            subprocess.run(["systemctl", "--user", "start", "fedifollow-worker"], check=True)


if __name__ == "__main__":
    main()
