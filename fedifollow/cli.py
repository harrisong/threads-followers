import argparse
import base64
import getpass
import hashlib
import json
import os
import secrets
import sqlite3
import sys
import time
from datetime import date
from pathlib import Path
from urllib.parse import urlencode

from .client import REDIRECT_URI, SCOPES, ApiError, Client, Deferred
from .deploy import DEFAULT_VERSION, compose, doctor, render, start
from .engine import Worker
from .store import Store


def output(value):
    print(json.dumps(value, indent=2))


def parser():
    root = argparse.ArgumentParser(
        description="Manage local Mastodon nodes and federated follow jobs"
    )
    root.add_argument("--state", default=os.environ.get("FEDIFOLLOW_STATE", ".fedifollow"))
    commands = root.add_subparsers(dest="command", required=True)
    commands.add_parser("doctor", help="Check Docker and local resources")
    commands.add_parser("init", help="Initialize the encrypted local account registry")
    commands.add_parser("status", help="Show nodes, accounts, targets, and queue totals")

    batches = commands.add_parser("batches").add_subparsers(dest="action", required=True)
    batches.add_parser("list", help="List resumable local provisioning batches")
    batch_status = batches.add_parser(
        "status", help="Show account and follow progress for one batch"
    )
    batch_status.add_argument("name")

    nodes = commands.add_parser("nodes").add_subparsers(dest="action", required=True)
    node_render = nodes.add_parser("render", help="Generate a multi-node Docker Compose deployment")
    node_render.add_argument("--domain", action="append")
    node_render.add_argument(
        "--local", action="store_true", help="Localhost-only trial with captured email"
    )
    node_render.add_argument(
        "--mailpit", action="store_true", help="Capture outgoing email locally during setup"
    )
    node_render.add_argument("--output", default="deploy")
    node_render.add_argument("--version", default=DEFAULT_VERSION)
    node_start = nodes.add_parser("start", help="Initialize databases and start generated nodes")
    node_start.add_argument("--directory", default="deploy")
    node_add = nodes.add_parser("add", help="Register an existing Mastodon node")
    node_add.add_argument("name")
    node_add.add_argument("url")
    node_add.add_argument(
        "--proxy-env", help="Environment variable containing a fixed HTTP proxy URL"
    )
    for action in ("pause", "resume"):
        p = nodes.add_parser(action)
        p.add_argument("name")

    accounts = commands.add_parser("accounts").add_subparsers(dest="action", required=True)
    create = accounts.add_parser("create", help="Queue account registrations across nodes")
    create.add_argument("--nodes", nargs="+", required=True)
    create.add_argument("--count", type=int, required=True)
    create.add_argument("--prefix", default="reader")
    create.add_argument(
        "--email-template", required=True, help="Supports {username}, {node}, {index}"
    )
    create.add_argument("--date-of-birth", type=date.fromisoformat)
    accounts.add_parser("list")
    for action in ("connect", "resume", "credentials"):
        p = accounts.add_parser(action)
        p.add_argument("id", type=int)
    confirm = accounts.add_parser(
        "confirm-local", help="Confirm operator-managed accounts on generated local nodes"
    )
    confirm.add_argument("id", type=int, nargs="?")
    confirm.add_argument(
        "--all", action="store_true", help="Confirm all registered local accounts in this registry"
    )
    imported = accounts.add_parser(
        "import", help="Import a user token from an environment variable"
    )
    imported.add_argument("--node", required=True)
    imported.add_argument("--username", required=True)
    imported.add_argument("--token-env", required=True)

    targets = commands.add_parser("targets").add_subparsers(dest="action", required=True)
    target_add = targets.add_parser("add")
    target_add.add_argument("handles", nargs="*")
    target_add.add_argument("--file", type=Path, help="One handle or Threads profile URL per line")
    targets.add_parser("list")

    queue = commands.add_parser("queue").add_subparsers(dest="action", required=True)
    follow = queue.add_parser("follow", help="Queue each selected account/target pair once")
    follow.add_argument("--accounts", nargs="+", type=int)
    follow.add_argument("--targets", nargs="+", type=int)
    listing = queue.add_parser("list")
    listing.add_argument("--limit", type=int, default=100)
    retry = queue.add_parser("retry", help="Retry a specific stopped job after resolving its cause")
    retry.add_argument("id", type=int)
    events = queue.add_parser("events")
    events.add_argument("--limit", type=int, default=100)

    worker = commands.add_parser("worker", help="Process durable jobs")
    worker.add_argument("--once", action="store_true", help="Process currently due jobs and exit")
    worker.add_argument("--interval", type=float, default=5, help="Seconds between jobs")
    worker.add_argument(
        "--via-docker",
        action="store_true",
        help="Use generated nodes' container APIs for local setup",
    )
    return root


def resume_account(store, account_id):
    account = store.account(account_id)
    if not account["token"]:
        raise ValueError("No saved token. Use accounts connect to recover an existing account")
    with store.transaction():
        store.db.execute(
            "UPDATE accounts SET status='awaiting_confirmation' WHERE id=?", (account_id,)
        )
        store.enqueue("verify", account_id)
        store.db.execute(
            "UPDATE jobs SET state='queued',next_at=0,failures=0 WHERE account=? AND kind='verify'",
            (account_id,),
        )
        store.db.execute(
            "UPDATE jobs SET state='queued',next_at=0 WHERE account=? AND kind='follow' AND state='paused'",
            (account_id,),
        )


def connect(store, account_id):
    account = store.account(account_id)
    node = store.node(account["node"])
    client = Client(store, node)
    try:
        app = client.ensure_app()
        verifier = secrets.token_urlsafe(48)
        challenge = (
            base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest())
            .decode()
            .rstrip("=")
        )
        query = urlencode(
            {
                "response_type": "code",
                "client_id": app["client_id"],
                "redirect_uri": REDIRECT_URI,
                "scope": SCOPES,
                "force_login": "true",
                "code_challenge": challenge,
                "code_challenge_method": "S256",
            }
        )
        print(
            f"Sign in as {account['username']} and authorize this URL:\n{node['url']}/oauth/authorize?{query}"
        )
        code = getpass.getpass("Authorization code: ")
        token = client.request(
            "POST",
            "/oauth/token",
            data={
                "grant_type": "authorization_code",
                "code": code,
                "client_id": app["client_id"],
                "client_secret": app["client_secret"],
                "redirect_uri": REDIRECT_URI,
                "code_verifier": verifier,
            },
        )["access_token"]
        profile = client.request("GET", "/api/v1/accounts/verify_credentials", token=token)
        if profile["username"].lower() != account["username"].lower():
            raise ValueError("Authorized account has a different username")
        with store.transaction():
            store.db.execute(
                "UPDATE accounts SET token=?,registration_started=0 WHERE id=?",
                (store.seal(token), account_id),
            )
            store.db.execute(
                "UPDATE jobs SET state='done',message='Account recovered with OAuth' "
                "WHERE kind='register' AND account=?",
                (account_id,),
            )
        resume_account(store, account_id)
    finally:
        client.close()


def account_command(store, args):
    if args.action == "create":
        ids = store.create_accounts(
            args.nodes,
            args.count,
            args.prefix,
            args.email_template,
            args.date_of_birth.isoformat() if args.date_of_birth else None,
        )
        output({"queued_account_ids": ids})
    elif args.action == "list":
        output(store.rows("SELECT id,node,username,email,status FROM accounts ORDER BY id"))
    elif args.action == "import":
        token = os.environ.get(args.token_env)
        if not token:
            raise ValueError("Token environment variable is empty")
        node = store.node(args.node)
        client = Client(store, node)
        try:
            profile = client.request("GET", "/api/v1/accounts/verify_credentials", token=token)
            if profile["username"].lower() != args.username.lower():
                raise ValueError("Token does not match the supplied username")
        finally:
            client.close()
        with store.transaction():
            store.db.execute(
                "INSERT INTO accounts(node,username,token) VALUES(?,?,?) "
                "ON CONFLICT(node,username) DO UPDATE SET token=excluded.token,registration_started=0",
                (args.node, args.username, store.seal(token)),
            )
            account = store.one(
                "SELECT * FROM accounts WHERE node=? AND username=?", (args.node, args.username)
            )
            store.db.execute(
                "UPDATE jobs SET state='done' WHERE kind='register' AND account=?", (account["id"],)
            )
        resume_account(store, account["id"])
        output({"account_id": account["id"]})
    elif args.action == "connect":
        connect(store, args.id)
        output({"account_id": args.id, "verification": "queued"})
    elif args.action == "resume":
        resume_account(store, args.id)
        output({"account_id": args.id, "verification": "queued"})
    elif args.action == "confirm-local":
        if bool(args.id) == args.all:
            raise ValueError("Supply either an account ID or --all")
        accounts = (
            [store.account(args.id)]
            if args.id
            else store.rows(
                "SELECT a.* FROM accounts a JOIN nodes n ON n.name=a.node "
                "WHERE n.compose_file IS NOT NULL AND a.email IS NOT NULL AND a.token IS NOT NULL "
                "AND a.status IN ('awaiting_confirmation','paused')"
            )
        )
        confirmed = []
        for account in accounts:
            node = store.node(account["node"])
            if not node["compose_file"] or not node["service"] or not account["email"]:
                raise ValueError(
                    "This command requires a generated local node and a registered email"
                )
            compose(
                Path(node["compose_file"]).parent,
                "exec",
                "-T",
                node["service"],
                "bin/tootctl",
                "accounts",
                "modify",
                account["username"],
                "--email",
                account["email"],
                "--confirm",
                "--approve",
            )
            if account["token"]:
                resume_account(store, account["id"])
            confirmed.append(account["id"])
        output({"confirmed_account_ids": confirmed})
    elif args.action == "credentials":
        if not sys.stdout.isatty():
            raise ValueError("Credentials are shown only in an interactive terminal")
        account = store.account(args.id)
        output(
            {
                "username": account["username"],
                "email": account["email"],
                "password": store.unseal(account["password"]),
            }
        )


def dispatch(store, args):
    if args.command == "init":
        output({"state_directory": str(store.directory)})
    elif args.command == "batches":
        if args.action == "list":
            output(
                [
                    {"name": row["name"], **json.loads(row["config"])}
                    for row in store.rows("SELECT name,config FROM batches ORDER BY name")
                ]
            )
        else:
            batch = store.one("SELECT * FROM batches WHERE name=?", (args.name,))
            config = json.loads(batch["config"])
            ids = json.loads(batch["account_ids"])
            target = store.one("SELECT id FROM targets WHERE handle=?", (config["target"],))
            output(
                {
                    "batch": args.name,
                    "node": config["node"],
                    "target": config["target"],
                    "requested_accounts": config["count"],
                    "account_id_range": [min(ids), max(ids)],
                    "accounts": store.rows(
                        "SELECT a.status,COUNT(*) AS count FROM accounts a "
                        "JOIN json_each(?) member ON member.value=a.id GROUP BY a.status",
                        (batch["account_ids"],),
                    ),
                    "follows": store.rows(
                        "SELECT j.state,COUNT(*) AS count,MIN(j.next_at) AS next_at FROM jobs j "
                        "JOIN json_each(?) member ON member.value=j.account "
                        "WHERE j.kind='follow' AND j.target=? GROUP BY j.state",
                        (batch["account_ids"], target["id"]),
                    ),
                }
            )
    elif args.command == "nodes":
        if args.action == "render":
            domains = args.domain or (["localhost"] if args.local else [])
            names = [f"node{number}" for number in range(1, len(domains) + 1)]
            if any(store.rows("SELECT name FROM nodes WHERE name=?", (name,)) for name in names):
                raise ValueError(
                    "Generated node names already exist; use a separate state directory for another deployment"
                )
            manifest = render(
                args.output, domains, args.version, local=args.local, mailpit=args.mailpit
            )
            with store.transaction():
                for node in manifest["nodes"]:
                    store.add_node(
                        node["name"],
                        f"https://{node['domain']}",
                        compose_file=str(Path(args.output).resolve() / "compose.yaml"),
                        service=node["service"],
                        ca_file=str(Path(args.output).resolve() / "caddy-root.crt")
                        if args.local
                        else None,
                    )
            output({"directory": str(Path(args.output).resolve()), **manifest})
        elif args.action == "start":
            start(args.directory)
        elif args.action == "add":
            store.add_node(args.name, args.url, args.proxy_env)
            output({"node": args.name})
        else:
            store.node(args.name)
            store.db.execute(
                "UPDATE nodes SET status=? WHERE name=?",
                ("active" if args.action == "resume" else "paused", args.name),
            )
            output({"node": args.name, "status": args.action})
    elif args.command == "accounts":
        account_command(store, args)
    elif args.command == "targets":
        if args.action == "add":
            handles = args.handles[:]
            if args.file:
                handles += [
                    line.strip()
                    for line in args.file.read_text().splitlines()
                    if line.strip() and not line.lstrip().startswith("#")
                ]
            if not handles:
                raise ValueError("Supply target handles or --file")
            output({"targets": store.add_targets(handles)})
        else:
            output(store.rows("SELECT * FROM targets ORDER BY id"))
    elif args.command == "queue":
        if args.action == "follow":
            output({"new_jobs": store.queue_follows(args.accounts, args.targets)})
        elif args.action == "retry":
            job = store.one("SELECT * FROM jobs WHERE id=?", (args.id,))
            account = store.account(job["account"])
            if job["state"] in ("running", "done", "queued"):
                raise ValueError("Only stopped jobs can be retried")
            if job["kind"] == "register" and account["registration_started"]:
                raise ValueError(
                    "Registration outcome is uncertain; use accounts connect to recover"
                )
            if job["kind"] == "register":
                store.db.execute(
                    "UPDATE accounts SET status='planned' WHERE id=?", (account["id"],)
                )
            store.finish(job, "queued", "Explicit retry requested", failures=0, checks=0)
            output({"job": args.id, "state": "queued"})
        elif args.action == "events":
            output(store.rows("SELECT * FROM events ORDER BY id DESC LIMIT ?", (args.limit,)))
        else:
            output(store.rows("SELECT * FROM jobs ORDER BY id DESC LIMIT ?", (args.limit,)))
    elif args.command == "worker":
        if args.interval < 0.1:
            raise ValueError("Worker interval must be at least 0.1 seconds")
        store.recover()
        worker = Worker(store, via_docker=args.via_docker)
        while True:
            processed = worker.step()
            if not processed and args.once:
                break
            time.sleep(args.interval)
    elif args.command == "status":
        output(
            {
                "nodes": store.rows("SELECT name,url,status,cooldown FROM nodes ORDER BY name"),
                "accounts": store.rows(
                    "SELECT status,COUNT(*) AS count FROM accounts GROUP BY status"
                ),
                "targets": store.one("SELECT COUNT(*) AS count FROM targets")["count"],
                "jobs": store.rows(
                    "SELECT kind,state,COUNT(*) AS count,MIN(next_at) AS next_at FROM jobs GROUP BY kind,state"
                ),
            }
        )


def main():
    args = parser().parse_args()
    store = None
    try:
        if args.command == "doctor":
            output(doctor())
            return 0
        store = Store(args.state)
        # Serialize remote account operations and worker recovery. Read-only views,
        # scheduling, and node pause/resume remain available while a worker runs.
        exclusive = (
            args.command == "worker"
            or (
                args.command == "accounts"
                and args.action in ("import", "connect", "confirm-local", "resume")
            )
            or (args.command == "queue" and args.action == "retry")
        )
        if exclusive:
            with store.worker_lock():
                dispatch(store, args)
        else:
            dispatch(store, args)
        return 0
    except Deferred as error:
        print(
            f"Node cooling down until Unix timestamp {error.until:.0f}; retry later",
            file=sys.stderr,
        )
        return 1
    except (ValueError, ApiError, OSError, sqlite3.Error, KeyError) as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("Stopped. Pending work remains in the durable queue.", file=sys.stderr)
        return 130
    finally:
        if store:
            store.close()


if __name__ == "__main__":
    raise SystemExit(main())
