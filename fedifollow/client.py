import os
import random
import ssl
import time
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from pathlib import Path

import httpx

SCOPES = "read:accounts read:search read:follows write:accounts write:follows"
REDIRECT_URI = "urn:ietf:wg:oauth:2.0:oob"


class Deferred(Exception):
    def __init__(self, until):
        self.until = until


class ApiError(Exception):
    def __init__(self, status, path, retry_at=0):
        self.status = status
        self.path = path
        self.retry_at = retry_at
        super().__init__(f"HTTP {status or 'network error'} at {path}")


def retry_time(headers, now, failures=0):
    candidates = []
    retry = headers.get("retry-after", "")
    try:
        candidates.append(now + max(0, float(retry)))
    except ValueError:
        try:
            candidates.append(parsedate_to_datetime(retry).timestamp())
        except (ValueError, TypeError, OverflowError):
            pass
    reset = headers.get("x-ratelimit-reset", "")
    try:
        date = datetime.fromisoformat(reset)
        candidates.append(date.replace(tzinfo=date.tzinfo or UTC).timestamp())
    except ValueError:
        pass
    future = [value for value in candidates if value > now]
    if future:
        return max(future) + 1
    return now + min(3600, 60 * 2 ** min(failures, 6)) + random.uniform(0, 10)


class Client:
    def __init__(self, store, node, transport=None, clock=time.time, failures=0):
        self.store = store
        self.name = node["name"]
        self.clock = clock
        self.failures = failures
        proxy = None
        if node["proxy_env"]:
            proxy = os.environ.get(node["proxy_env"])
            if not proxy:
                raise ValueError(f"Set the proxy environment variable {node['proxy_env']}")
        verify = True
        if node.get("ca_file"):
            if not Path(node["ca_file"]).is_file():
                raise ValueError("Local certificate is not ready; run nodes start first")
            verify = ssl.create_default_context(cafile=node["ca_file"])
        self.http = httpx.Client(
            base_url=node["url"],
            timeout=30,
            follow_redirects=False,
            trust_env=False,
            proxy=proxy,
            transport=transport,
            verify=verify,
            headers={"User-Agent": "fedifollow/0.1", "Accept": "application/json"},
        )

    def close(self):
        self.http.close()

    def request(self, method, path, token=None, data=None, params=None, failures=None):
        failures = self.failures if failures is None else failures
        now = self.clock()
        node = self.store.node(self.name)
        if node["cooldown"] > now:
            raise Deferred(node["cooldown"])
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        try:
            response = self.http.request(method, path, headers=headers, data=data, params=params)
        except httpx.RequestError:
            raise ApiError(0, path, retry_time({}, self.clock(), failures)) from None
        now = self.clock()
        until = 0
        if (
            response.status_code == 429
            or response.status_code >= 500
            or response.headers.get("x-ratelimit-remaining") == "0"
        ):
            until = retry_time(response.headers, now, failures)
        if until:
            self.store.db.execute(
                "UPDATE nodes SET cooldown=MAX(cooldown,?) WHERE name=?", (until, self.name)
            )
        if not response.is_success:
            # Don't copy remote error bodies, tokens, or request data into logs.
            raise ApiError(response.status_code, path, until)
        try:
            return response.json()
        except ValueError:
            # A successful write with an unreadable response has an uncertain outcome.
            raise ApiError(0, path, retry_time({}, now, failures)) from None

    def ensure_app(self):
        node = self.store.node(self.name)
        app = self.store.unseal(node["app"])
        if not app:
            app = self.request(
                "POST",
                "/api/v1/apps",
                data={
                    "client_name": "FediFollow",
                    "redirect_uris": REDIRECT_URI,
                    "scopes": SCOPES,
                },
            )
            if not app.get("client_id") or not app.get("client_secret"):
                raise ValueError("Node returned invalid OAuth application credentials")
            self.store.db.execute(
                "UPDATE nodes SET app=? WHERE name=?", (self.store.seal(app), self.name)
            )
        return app

    def app_token(self):
        node = self.store.node(self.name)
        token = self.store.unseal(node["app_token"])
        if token:
            return token
        app = self.ensure_app()
        response = self.request(
            "POST",
            "/oauth/token",
            data={
                "grant_type": "client_credentials",
                "client_id": app["client_id"],
                "client_secret": app["client_secret"],
                "scope": SCOPES,
            },
        )
        if not response.get("access_token"):
            raise ValueError("Node did not return an application token")
        token = response["access_token"]
        self.store.db.execute(
            "UPDATE nodes SET app_token=? WHERE name=?", (self.store.seal(token), self.name)
        )
        return token
