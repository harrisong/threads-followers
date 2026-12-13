import time
from urllib.parse import quote, urlparse

from .client import ApiError, Client, Deferred
from .local import ContainerTransport


class Worker:
    def __init__(self, store, transport=None, clock=time.time, via_docker=False):
        self.store = store
        self.transport = transport
        self.clock = clock
        self.via_docker = via_docker

    def step(self):
        job = self.store.claim(self.clock())
        if job is None:
            return False
        account = self.store.account(job["account"])
        client = None
        try:
            node = self.store.node(account["node"])
            transport = ContainerTransport(node) if self.via_docker else self.transport
            client = Client(
                self.store,
                node,
                transport,
                self.clock,
                failures=job["failures"],
            )
            if job["kind"] == "register":
                self.register(client, job, account)
            elif job["kind"] == "verify":
                self.verify(client, job, account)
            else:
                self.follow(client, job, account)
        except Deferred as error:
            self.store.finish(job, "queued", "Waiting for node cooldown", error.until)
        except ApiError as error:
            self.handle_error(job, account, error)
        except (ValueError, KeyError, TypeError, IndexError, AttributeError) as error:
            uncertain = (
                job["kind"] == "register"
                and self.store.account(account["id"])["registration_started"]
            )
            state = "needs_review" if uncertain else "paused"
            # Error strings can include externally supplied values; keep events structural.
            self.store.finish(
                job, state, f"Invalid configuration or response ({type(error).__name__})"
            )
            if uncertain:
                self.store.db.execute(
                    "UPDATE accounts SET status='needs_review' WHERE id=?", (account["id"],)
                )
        finally:
            if client:
                client.close()
        return True

    def register(self, client, job, account):
        if account["token"]:
            self.store.enqueue("verify", account["id"])
            self.store.finish(job, "done", "Account token already stored")
            return
        if account["registration_started"]:
            self.store.finish(
                job, "needs_review", "Reconnect account; registration outcome unknown"
            )
            return
        app_token = client.app_token()
        data = {
            "username": account["username"],
            "email": account["email"],
            "password": self.store.unseal(account["password"]),
            "agreement": "true",
            "locale": "en",
            "reason": "Operator-managed automated account",
        }
        if account["date_of_birth"]:
            data["date_of_birth"] = account["date_of_birth"]
        # Persist intent before the non-idempotent request. Never blindly replay an
        # account creation after timeout, process crash, or an ambiguous 5xx response.
        self.store.db.execute(
            "UPDATE accounts SET registration_started=1 WHERE id=?", (account["id"],)
        )
        try:
            result = client.request("POST", "/api/v1/accounts", token=app_token, data=data)
        except Deferred:
            self.store.db.execute(
                "UPDATE accounts SET registration_started=0 WHERE id=?", (account["id"],)
            )
            raise
        token = result.get("access_token")
        if not token:
            raise ValueError("No account token returned")
        with self.store.transaction():
            self.store.db.execute(
                "UPDATE accounts SET token=?,status='awaiting_confirmation',registration_started=0 "
                "WHERE id=?",
                (self.store.seal(token), account["id"]),
            )
            self.store.enqueue("verify", account["id"])
        self.store.finish(job, "done", "Account created; awaiting email confirmation/approval")

    def verify(self, client, job, account):
        token = self.store.unseal(account["token"])
        if not token:
            raise ValueError("Connect the account first")
        profile = client.request("GET", "/api/v1/accounts/verify_credentials", token=token)
        if profile.get("username", "").lower() != account["username"].lower():
            self.store.finish(job, "paused", "Token belongs to a different username")
            self.store.db.execute(
                "UPDATE accounts SET status='paused' WHERE id=?", (account["id"],)
            )
            return
        updates = {"bot": "true"}
        if not profile.get("note"):
            updates["note"] = "Automated account managed by this server's operator."
        client.request(
            "PATCH",
            "/api/v1/accounts/update_credentials",
            token=token,
            data=updates,
        )
        self.store.db.execute("UPDATE accounts SET status='active' WHERE id=?", (account["id"],))
        self.store.finish(job, "done", "Credentials verified; automated profile enabled")

    def follow(self, client, job, account):
        token = self.store.unseal(account["token"])
        target = self.store.one("SELECT * FROM targets WHERE id=?", (job["target"],))
        remote_id = job["remote_id"]
        if not remote_id:
            result = client.request(
                "GET",
                "/api/v2/search",
                token=token,
                params={
                    "q": target["handle"],
                    "type": "accounts",
                    "resolve": "true",
                    "limit": 5,
                },
            )
            local_domain = urlparse(self.store.node(account["node"])["url"]).hostname

            def full_handle(candidate):
                handle = candidate.get("acct", "").lower()
                return handle if "@" in handle else f"{handle}@{local_domain}"

            matches = [
                candidate
                for candidate in result["accounts"]
                if full_handle(candidate) == target["handle"].lower()
                and not candidate.get("suspended")
                and not candidate.get("moved")
            ]
            if len(matches) != 1:
                self.store.finish(
                    job, "unavailable", "Exact federated profile not found on this node"
                )
                return
            remote_id = str(matches[0]["id"])
            self.store.db.execute("UPDATE jobs SET remote_id=? WHERE id=?", (remote_id, job["id"]))
        relationships = client.request(
            "GET", "/api/v1/accounts/relationships", token=token, params={"id[]": remote_id}
        )
        relation = next((row for row in relationships if str(row["id"]) == remote_id), None)
        if relation is None:
            raise ValueError("No relationship returned")
        if (
            relation.get("blocking")
            or relation.get("blocked_by")
            or relation.get("domain_blocking")
        ):
            self.store.finish(job, "blocked", "Account or domain block reported by Mastodon")
        elif relation.get("following"):
            self.store.finish(job, "done", "Following confirmed by Mastodon relationship lookup")
        elif relation.get("requested") or job["submitted"]:
            checks = job["checks"] + 1
            if checks >= 144:
                self.store.finish(
                    job, "awaiting_remote", "Remote follow still unconfirmed after 144 checks"
                )
            else:
                self.store.finish(
                    job,
                    "queued",
                    "Awaiting remote follow acceptance",
                    self.clock() + 600,
                    checks=checks,
                    submitted=1,
                )
        else:
            client.request(
                "POST",
                f"/api/v1/accounts/{quote(remote_id, safe='')}/follow",
                token=token,
                data={"reblogs": "false", "notify": "false"},
                failures=job["failures"],
            )
            # Mastodon's POST response can optimistically report following=true before
            # a remote Accept arrives. Always verify using a later relationships GET.
            self.store.finish(
                job,
                "queued",
                "Follow submitted; checking remote acceptance later",
                self.clock() + 60,
                submitted=1,
            )

    def handle_error(self, job, account, error):
        registering = job["kind"] == "register" and error.path == "/api/v1/accounts"
        if registering and (error.status == 0 or error.status >= 500):
            self.store.db.execute(
                "UPDATE accounts SET status='needs_review' WHERE id=?", (account["id"],)
            )
            self.store.finish(
                job, "needs_review", "Registration outcome uncertain; reconnect the account"
            )
            return
        if registering:
            self.store.db.execute(
                "UPDATE accounts SET registration_started=0 WHERE id=?", (account["id"],)
            )
        if error.status == 429:
            # Rate-limit waiting does not consume the transient failure budget.
            self.store.finish(
                job, "queued", "Rate limited; retaining job for cooldown", error.retry_at
            )
        elif error.status == 0 or error.status >= 500:
            failures = job["failures"] + 1
            self.store.finish(
                job,
                "failed" if failures >= 8 else "queued",
                str(error),
                error.retry_at,
                failures=failures,
            )
        elif error.status in (401, 403):
            self.store.db.execute(
                "UPDATE accounts SET status='paused' WHERE id=?", (account["id"],)
            )
            if job["kind"] == "register":
                self.store.db.execute(
                    "UPDATE nodes SET status='paused' WHERE name=?", (account["node"],)
                )
                if error.status == 401:
                    # Retire cached invalid app credentials, so an explicit retry can
                    # obtain a fresh token/application instead of reusing a revoked one.
                    self.store.db.execute(
                        "UPDATE nodes SET app_token=NULL,app=CASE WHEN ?='/oauth/token' "
                        "THEN NULL ELSE app END WHERE name=?",
                        (error.path, account["node"]),
                    )
            if job["kind"] == "verify":
                reason = "Check email confirmation, approval, token scopes, or account restriction"
            else:
                reason = "Authorization or block response; resolve it before retrying"
            self.store.finish(job, "paused", reason)
        elif error.status in (404, 410) and job["kind"] == "follow":
            self.store.finish(job, "unavailable", "Profile unavailable through this Mastodon node")
        else:
            self.store.finish(job, "failed", str(error))
