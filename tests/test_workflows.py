import importlib.util
import json
import sqlite3
import stat
from datetime import UTC, datetime
from email.utils import format_datetime
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs

import httpx
import pytest
import yaml

from fedifollow.cli import main
from fedifollow.client import Client, Deferred, retry_time
from fedifollow.deploy import render
from fedifollow.engine import Worker
from fedifollow.local import ContainerTransport
from fedifollow.store import Store, target_handle


@pytest.fixture
def provisioner():
    specification = importlib.util.spec_from_file_location(
        "provision_local_batch", Path(__file__).parents[1] / "ops" / "provision_local_batch.py"
    )
    module = importlib.util.module_from_spec(specification)
    specification.loader.exec_module(module)
    return module


def test_named_batch_resumes_exact_accounts_without_creating_more(store, provisioner):
    config = {
        "node": "one",
        "count": 2,
        "prefix": "reader",
        "email_template": "{username}@example.com",
        "target": "example@threads.net",
    }
    original = provisioner.plan_batch(store, "batch-one", config)
    assert provisioner.plan_batch(store, "batch-one", config) == original
    with pytest.raises(ValueError, match="different parameters"):
        provisioner.plan_batch(store, "batch-one", {**config, "count": 3})
    assert store.one("SELECT COUNT(*) AS n FROM accounts")["n"] == 2


def test_batch_receipt_and_account_plan_commit_atomically(store):
    batch = {"name": "one", "config": {"count": 2}}
    store.create_accounts(["one"], 2, "reader", "{username}@example.com", batch=batch)
    with pytest.raises(sqlite3.IntegrityError):
        store.create_accounts(["one"], 2, "reader", "{username}@example.com", batch=batch)
    assert store.one("SELECT COUNT(*) AS n FROM accounts")["n"] == 2
    assert store.one("SELECT COUNT(*) AS n FROM jobs")["n"] == 2


def test_partial_provisioning_preserves_completed_accounts_and_holds_unknown_ones(
    store, provisioner
):
    ids = store.create_accounts(["one"], 2, "reader", "{username}@example.com")
    accounts = [store.account(account_id) for account_id in ids]
    store.add_targets(["example@threads.net", "other@mastodon.social"])
    receipt = {
        "registry_id": ids[0],
        "username": accounts[0]["username"],
        "email": accounts[0]["email"],
        "confirmed": True,
        "approved": True,
        "access_token": "sensitive-new-token",
    }
    with pytest.raises(ValueError, match="incomplete"):
        provisioner.apply_receipts(store, accounts, 1, "FEDIFOLLOW_RESULT " + json.dumps(receipt))
    saved = store.account(ids[0])
    assert store.unseal(saved["token"]) == "sensitive-new-token"
    assert "sensitive-new-token" not in saved["token"]
    assert store.account(ids[1])["status"] == "needs_review"
    assert store.account(ids[1])["token"] is None
    assert store.rows("SELECT account,target FROM jobs WHERE kind='follow'") == [
        {"account": ids[0], "target": 1}
    ]
    assert (
        store.one("SELECT state FROM jobs WHERE kind='register' AND account=?", (ids[0],))["state"]
        == "done"
    )
    assert (
        store.one("SELECT state FROM jobs WHERE kind='register' AND account=?", (ids[1],))["state"]
        == "needs_review"
    )


def test_provisioning_rejects_token_for_wrong_identity(store, provisioner):
    account_id = store.create_accounts(["one"], 1, "reader", "{username}@example.com")[0]
    account = store.account(account_id)
    store.add_targets(["example@threads.net"])
    receipt = {
        "registry_id": account_id,
        "username": "someone_else",
        "email": account["email"],
        "confirmed": True,
        "approved": True,
        "access_token": "wrong-token",
    }
    with pytest.raises(ValueError, match="incomplete"):
        provisioner.apply_receipts(store, [account], 1, "FEDIFOLLOW_RESULT " + json.dumps(receipt))
    assert store.account(account_id)["token"] is None
    assert not store.rows("SELECT * FROM jobs WHERE kind='follow'")


def test_due_acceptance_checks_are_not_starved_by_new_batch_work(store):
    account_id = account(store)
    store.add_targets(["first@threads.net", "second@threads.net"])
    store.queue_follows([account_id])
    jobs = store.rows("SELECT * FROM jobs ORDER BY id")
    store.db.execute("UPDATE jobs SET submitted=1,next_at=50 WHERE id=?", (jobs[1]["id"],))
    assert store.claim(49)["id"] == jobs[0]["id"]
    store.db.execute("UPDATE jobs SET state='queued' WHERE id=?", (jobs[0]["id"],))
    assert store.claim(50)["id"] == jobs[1]["id"]


def test_batch_status_counts_only_its_accounts_and_target(store, provisioner, monkeypatch, capsys):
    store.add_targets(["example@threads.net", "other@mastodon.social"])
    config = {
        "node": "one",
        "count": 2,
        "prefix": "reader",
        "email_template": "{username}@example.com",
        "target": "example@threads.net",
    }
    ids = provisioner.plan_batch(store, "batch-one", config)
    unrelated = account(store)
    store.queue_follows([*ids, unrelated])
    monkeypatch.setattr(
        "sys.argv",
        ["fedifollow", "--state", str(store.directory), "batches", "status", "batch-one"],
    )
    assert main() == 0
    result = json.loads(capsys.readouterr().out)
    assert result["requested_accounts"] == 2
    assert result["accounts"] == [{"status": "planned", "count": 2}]
    assert result["follows"] == [{"state": "queued", "count": 2, "next_at": 0.0}]


@pytest.fixture
def store(tmp_path):
    value = Store(tmp_path / "state")
    value.add_node("one", "https://social.example.com")
    yield value
    value.close()


def account(store, username="reader", active=True):
    account_id = store.db.execute(
        "INSERT INTO accounts(node,username,email,token,password,status) VALUES(?,?,?,?,?,?)",
        (
            "one",
            username,
            f"{username}@example.com",
            store.seal("secret-user-token") if active else None,
            store.seal("secret-password"),
            "active" if active else "planned",
        ),
    ).lastrowid
    return account_id


def follow_job(store):
    account_id = account(store)
    store.add_targets(["@example@threads.net"])
    store.queue_follows()
    return account_id, store.one("SELECT * FROM jobs")


def test_registration_survives_restart_and_waits_for_confirmation(store):
    account_id = account(store, active=False)
    store.enqueue("register", account_id)
    calls = []

    def handler(request):
        calls.append((request.method, request.url.path))
        if request.url.path == "/api/v1/apps":
            return httpx.Response(200, json={"client_id": "id", "client_secret": "client-secret"})
        if request.url.path == "/oauth/token":
            return httpx.Response(200, json={"access_token": "app-token"})
        if request.url.path == "/api/v1/accounts":
            assert request.headers["authorization"] == "Bearer app-token"
            return httpx.Response(200, json={"access_token": "new-user-token"})
        if request.url.path.endswith("verify_credentials"):
            return httpx.Response(403, json={"error": "Email not confirmed"})
        raise AssertionError(request.url)

    worker = Worker(store, httpx.MockTransport(handler))
    assert worker.step()
    assert store.account(account_id)["status"] == "awaiting_confirmation"
    reopened = Store(store.directory)
    try:
        assert reopened.unseal(reopened.account(account_id)["token"]) == "new-user-token"
        assert Worker(reopened, httpx.MockTransport(handler)).step()
        assert reopened.account(account_id)["status"] == "paused"
        assert not Worker(reopened, httpx.MockTransport(handler)).step()
        assert calls.count(("POST", "/api/v1/accounts")) == 1
    finally:
        reopened.close()


@pytest.mark.parametrize("outcome", ["timeout", "server-error", "bad-json"])
def test_ambiguous_registration_is_never_automatically_replayed(store, outcome):
    account_id = account(store, active=False)
    store.enqueue("register", account_id)
    store.db.execute("UPDATE nodes SET app_token=?", (store.seal("app-token"),))
    calls = []

    def handler(request):
        calls.append(request)
        if outcome == "timeout":
            raise httpx.ReadTimeout("possibly accepted", request=request)
        if outcome == "server-error":
            return httpx.Response(502)
        return httpx.Response(200, text="not json")

    worker = Worker(store, httpx.MockTransport(handler))
    assert worker.step()
    assert store.one("SELECT * FROM jobs")["state"] == "needs_review"
    store.recover()
    assert not worker.step()
    assert len(calls) == 1


def test_crashed_registration_requires_reconciliation(store):
    account_id = account(store, active=False)
    store.enqueue("register", account_id)
    store.db.execute("UPDATE jobs SET state='running'")
    store.db.execute("UPDATE accounts SET registration_started=1")
    store.recover()
    assert store.one("SELECT * FROM jobs")["state"] == "needs_review"
    assert store.account(account_id)["status"] == "needs_review"


def test_verification_preserves_existing_profile_bio(store):
    account_id = account(store)
    store.enqueue("verify", account_id)

    def handler(request):
        if request.method == "GET":
            return httpx.Response(200, json={"username": "reader", "note": "<p>Existing bio</p>"})
        assert parse_qs(request.content.decode()) == {"bot": ["true"]}
        return httpx.Response(200, json={"username": "reader", "bot": True})

    assert Worker(store, httpx.MockTransport(handler)).step()
    assert store.one("SELECT * FROM jobs")["state"] == "done"


def test_invalid_application_token_is_retired_before_explicit_retry(store):
    account_id = account(store, active=False)
    store.enqueue("register", account_id)
    store.db.execute("UPDATE nodes SET app_token=?", (store.seal("revoked-token"),))
    assert Worker(store, httpx.MockTransport(lambda _: httpx.Response(401))).step()
    assert store.node("one")["app_token"] is None
    assert store.node("one")["status"] == "paused"
    assert store.account(account_id)["registration_started"] == 0


def test_rate_limit_cools_entire_node_and_preserves_jobs(store):
    follow_job(store)
    now = [1000.0]
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(429, headers={"Retry-After": "120"})

    worker = Worker(store, httpx.MockTransport(handler), lambda: now[0])
    assert worker.step()
    job = store.one("SELECT * FROM jobs")
    assert job["state"] == "queued"
    assert job["failures"] == 0
    assert job["next_at"] == 1121
    assert not worker.step()
    now[0] = 1122
    assert worker.step()
    assert len(calls) == 2


def test_registration_429_is_safe_to_retry(store):
    account_id = account(store, active=False)
    store.enqueue("register", account_id)
    store.db.execute("UPDATE nodes SET app_token=?", (store.seal("app-token"),))
    worker = Worker(
        store, httpx.MockTransport(lambda _: httpx.Response(429, headers={"Retry-After": "60"}))
    )
    assert worker.step()
    assert store.account(account_id)["registration_started"] == 0
    assert store.one("SELECT * FROM jobs")["state"] == "queued"


def test_headers_respect_later_of_retry_after_and_rate_reset():
    now = 1_800_000_000
    date = format_datetime(datetime.fromtimestamp(now + 120, UTC), usegmt=True)
    reset = datetime.fromtimestamp(now + 240, UTC).isoformat()
    assert retry_time({"retry-after": date, "x-ratelimit-reset": reset}, now) == now + 241
    assert now + 60 <= retry_time({"retry-after": "invalid"}, now) <= now + 70


def test_successful_response_can_exhaust_rate_budget(store):
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(
            200, json={}, headers={"X-RateLimit-Remaining": "0", "Retry-After": "30"}
        )

    client = Client(store, store.node("one"), httpx.MockTransport(handler), lambda: 1000)
    try:
        assert client.request("GET", "/first") == {}
        with pytest.raises(Deferred):
            client.request("GET", "/second")
    finally:
        client.close()
    assert len(calls) == 1


def test_follow_post_does_not_count_as_remote_acceptance(store):
    follow_job(store)
    now = [1000.0]
    accepted = [False]
    submitted = [False]
    post_count = [0]

    def handler(request):
        if request.url.path == "/api/v2/search":
            return httpx.Response(
                200, json={"accounts": [{"id": "42", "acct": "example@threads.net"}]}
            )
        if request.url.path.endswith("relationships"):
            return httpx.Response(
                200,
                json=[
                    {
                        "id": "42",
                        "following": accepted[0],
                        "requested": submitted[0] and not accepted[0],
                    }
                ],
            )
        if request.method == "POST":
            post_count[0] += 1
            submitted[0] = True
            # Actual Mastodon can return this optimistic response for a remote account.
            return httpx.Response(200, json={"id": "42", "following": True, "requested": False})
        raise AssertionError(request.url)

    worker = Worker(store, httpx.MockTransport(handler), lambda: now[0])
    assert worker.step()
    assert store.one("SELECT * FROM jobs")["state"] == "queued"
    now[0] += 61
    assert worker.step()
    assert store.one("SELECT * FROM jobs")["state"] == "queued"
    accepted[0] = True
    now[0] += 601
    assert worker.step()
    assert store.one("SELECT * FROM jobs")["state"] == "done"
    assert post_count[0] == 1
    assert store.queue_follows() == 0


def test_search_requires_exact_actor_not_similar_name(store):
    follow_job(store)
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(200, json={"accounts": [{"id": "7", "acct": "example@other.net"}]})

    assert Worker(store, httpx.MockTransport(handler)).step()
    assert store.one("SELECT * FROM jobs")["state"] == "unavailable"
    assert len(calls) == 1


def test_block_stops_without_submitting_follow(store):
    follow_job(store)
    store.db.execute("UPDATE jobs SET remote_id='42'")
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(200, json=[{"id": "42", "blocked_by": True}])

    worker = Worker(store, httpx.MockTransport(handler))
    assert worker.step()
    assert not worker.step()
    assert store.one("SELECT * FROM jobs")["state"] == "blocked"
    assert all(request.method == "GET" for request in calls)


def test_revoked_token_pauses_other_follow_jobs(store):
    account_id, _ = follow_job(store)
    store.add_targets(["another@threads.net"])
    store.queue_follows()
    worker = Worker(store, httpx.MockTransport(lambda _: httpx.Response(401)))
    assert worker.step()
    assert not worker.step()
    assert store.account(account_id)["status"] == "paused"


def test_transient_errors_have_bounded_retries(store):
    follow_job(store)
    now = [1000.0]
    worker = Worker(store, httpx.MockTransport(lambda _: httpx.Response(503)), lambda: now[0])
    for attempt in range(8):
        assert worker.step()
        job = store.one("SELECT * FROM jobs")
        expected_delay = min(3600, 60 * 2 ** min(attempt, 6))
        assert now[0] + expected_delay <= job["next_at"] <= now[0] + expected_delay + 10
        now[0] += 10_000
    assert store.one("SELECT * FROM jobs")["state"] == "failed"
    assert not worker.step()


def test_accounts_distributed_and_queue_deduplicated(store):
    store.add_node("two", "https://other.example.com")
    ids = store.create_accounts(["one", "two"], 5, "reader", "ops+{node}-{username}@example.com")
    assert len(ids) == 5
    assert [row["node"] for row in store.rows("SELECT node FROM accounts ORDER BY id")] == [
        "one",
        "two",
        "one",
        "two",
        "one",
    ]
    store.add_targets(["alice", "https://www.threads.com/@bob", "@alice@threads.net"])
    assert store.queue_follows() == 10
    assert store.queue_follows() == 0


def test_bad_email_template_rolls_back_batch(store):
    with pytest.raises(ValueError, match="duplicate"):
        store.create_accounts(["one"], 2, "reader", "same@example.com")
    assert store.rows("SELECT * FROM accounts") == []
    assert store.rows("SELECT * FROM jobs") == []


def test_credentials_are_encrypted_and_worker_lock_is_exclusive(store):
    account_id = account(store)
    record = store.account(account_id)
    assert "secret-user-token" not in record["token"]
    assert store.unseal(record["token"]) == "secret-user-token"
    assert stat.S_IMODE((store.directory / "key").stat().st_mode) == 0o600
    with (
        store.worker_lock(),
        pytest.raises(ValueError, match="already running"),
        store.worker_lock(),
    ):
        pass


@pytest.mark.parametrize(
    "value",
    [
        "https://evil.example/@bob",
        "https://threads.com/@bob/post/123",
        "bob@bad/domain",
        "https://user:pass@threads.com/@bob",  # pragma: allowlist secret - synthetic invalid URL
    ],
)
def test_reject_ambiguous_targets(value):
    with pytest.raises(ValueError):
        target_handle(value)


def test_generated_nodes_have_isolated_storage_and_distinct_keys(tmp_path):
    directory = tmp_path / "deploy"
    manifest = render(directory, ["first.example.com", "second.example.com"])
    compose = yaml.safe_load((directory / "compose.yaml").read_text())
    assert len(manifest["nodes"]) == 2
    services = compose["services"]
    assert {name for name, service in services.items() if "ports" in service} == {"caddy"}
    assert services["node1-db"]["networks"] != services["node2-db"]["networks"]
    envs = [
        dict(line.split("=", 1) for line in (directory / f"node{i}.env").read_text().splitlines())
        for i in (1, 2)
    ]
    for key in (
        "SECRET_KEY_BASE",
        "DB_PASS",
        "VAPID_PRIVATE_KEY",
        "ACTIVE_RECORD_ENCRYPTION_PRIMARY_KEY",
    ):
        assert envs[0][key] != envs[1][key]
    assert services["node1-web"]["volumes"] != services["node2-web"]["volumes"]
    assert "first.example.com" in (directory / "Caddyfile").read_text()
    with pytest.raises(ValueError, match="already exists"):
        render(directory, ["first.example.com"])


def test_local_trial_has_loopback_ports_and_captured_email(tmp_path):
    directory = tmp_path / "local"
    manifest = render(directory, ["localhost"], local=True)
    configuration = yaml.safe_load((directory / "compose.yaml").read_text())
    assert manifest["local"] and manifest["mailpit"]
    assert all(
        port.startswith("127.0.0.1:")
        for service in configuration["services"].values()
        for port in service.get("ports", [])
    )
    assert configuration["networks"]["edge"]["internal"]
    assert "tls internal" in (directory / "Caddyfile").read_text()
    assert "SMTP_SERVER=mailpit" in (directory / "smtp.env").read_text()
    assert "LIMITED_FEDERATION_MODE=true" in (directory / "node1.env").read_text()


def test_public_hostname_can_capture_email_without_using_local_certificates(tmp_path):
    directory = tmp_path / "public"
    manifest = render(directory, ["social.example.com"], mailpit=True)
    configuration = yaml.safe_load((directory / "compose.yaml").read_text())
    assert not manifest["local"] and manifest["mailpit"]
    assert "tls internal" not in (directory / "Caddyfile").read_text()
    assert configuration["services"]["mailpit"]["ports"] == ["127.0.0.1:8025:8025"]
    assert "443:443" in configuration["services"]["caddy"]["ports"]


def test_local_target_handles_match_mastodon_short_account_names(store):
    account_id = account(store)
    store.add_targets(["target@social.example.com"])
    store.queue_follows([account_id])

    def handler(request):
        if request.url.path == "/api/v2/search":
            return httpx.Response(200, json={"accounts": [{"id": "42", "acct": "target"}]})
        if request.url.path.endswith("relationships"):
            return httpx.Response(200, json=[{"id": "42", "following": False, "requested": False}])
        assert request.method == "POST" and request.url.path.endswith("/42/follow")
        return httpx.Response(200, json={"id": "42", "following": True})

    assert Worker(store, httpx.MockTransport(handler)).step()
    assert store.one("SELECT * FROM jobs")["submitted"] == 1


def test_container_transport_keeps_credentials_out_of_process_arguments(store, monkeypatch):
    node = {**store.node("one"), "compose_file": "/tmp/compose.yaml", "service": "node1-web"}

    def run(arguments, **kwargs):
        assert "sensitive-token" not in str(arguments)
        config = kwargs["input"].decode()
        assert "Bearer sensitive-token" in config
        assert 'url = "http://127.0.0.1:3000/api/v1/accounts/42/follow"' in config
        assert 'header = "Host: social.example.com"' in config
        return SimpleNamespace(
            returncode=0,
            stdout=b'HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n{"following":true}',
        )

    monkeypatch.setattr("fedifollow.local.subprocess.run", run)
    client = Client(store, node, transport=ContainerTransport(node))
    try:
        assert client.request("POST", "/api/v1/accounts/42/follow", token="sensitive-token") == {
            "following": True
        }
    finally:
        client.close()


def test_container_transport_rejects_another_origin(store):
    node = {**store.node("one"), "compose_file": "/tmp/compose.yaml", "service": "node1-web"}
    with pytest.raises(httpx.ConnectError, match="does not belong"):
        ContainerTransport(node).handle_request(httpx.Request("GET", "https://other.example.com/"))


def test_cli_offline_flow(tmp_path, monkeypatch, capsys):
    state = str(tmp_path / "state")

    def invoke(*args):
        monkeypatch.setattr("sys.argv", ["fedifollow", "--state", state, *args])
        assert main() == 0
        return capsys.readouterr().out

    invoke("nodes", "add", "one", "https://social.example.com")
    invoke(
        "accounts",
        "create",
        "--nodes",
        "one",
        "--count",
        "2",
        "--email-template",
        "ops+{username}@example.com",
    )
    invoke("targets", "add", "alice", "bob")
    assert '"new_jobs": 4' in invoke("queue", "follow")
    status = invoke("status")
    assert '"planned"' in status
    assert "token" not in status
    assert (Path(state) / "state.sqlite3").exists()
