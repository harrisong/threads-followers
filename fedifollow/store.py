import fcntl
import json
import os
import re
import secrets
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlparse

from cryptography.fernet import Fernet, InvalidToken


def domain_name(value: str) -> str:
    value = value.lower().rstrip(".")
    if value == "localhost":
        return value
    if (
        len(value) > 253
        or "." not in value
        or not all(
            re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label)
            for label in value.split(".")
        )
    ):
        raise ValueError("Use a fully qualified domain name, without a scheme or path")
    return value


def node_url(value: str) -> str:
    url = urlparse(value)
    if (
        url.scheme != "https"
        or not url.hostname
        or url.username
        or url.password
        or url.query
        or url.fragment
        or url.path not in ("", "/")
        or url.port not in (None, 443)
    ):
        raise ValueError("Node URL must be an HTTPS origin, such as https://social.example.com")
    return "https://" + domain_name(url.hostname)


def target_handle(value: str) -> str:
    value = value.strip()
    if value.startswith("https://"):
        url = urlparse(value)
        if url.hostname not in ("threads.com", "www.threads.com", "threads.net", "www.threads.net"):
            raise ValueError("For other fediverse servers, supply username@domain instead of a URL")
        if url.username or url.password or url.port or url.query or url.fragment:
            raise ValueError("Use a plain Threads profile URL")
        value = url.path.strip("/")
        if not value.startswith("@") or "/" in value:
            raise ValueError("Expected a Threads profile URL, not a post URL")
        value = value[1:] + "@threads.net"
    value = value.removeprefix("@")
    if "@" not in value:
        value += "@threads.net"
    username, domain = value.rsplit("@", 1)
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", username):
        raise ValueError("Invalid target username")
    return username.lower() + "@" + domain_name(domain)


class Store:
    def __init__(self, directory: str | Path):
        self.directory = Path(directory).resolve()
        self.directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.directory.chmod(0o700)
        key = self.directory / "key"
        if (self.directory / "state.sqlite3").exists() and not key.exists():
            raise ValueError("State encryption key is missing; restore it from your backup")
        try:
            with key.open("xb") as stream:
                os.chmod(key, 0o600)
                stream.write(Fernet.generate_key())
        except FileExistsError:
            pass
        self.cipher = Fernet(key.read_bytes())
        database = self.directory / "state.sqlite3"
        self.db = sqlite3.connect(database, isolation_level=None, timeout=30)
        database.chmod(0o600)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS nodes (
                name TEXT PRIMARY KEY, url TEXT UNIQUE NOT NULL,
                app TEXT, app_token TEXT, cooldown REAL NOT NULL DEFAULT 0,
                status TEXT NOT NULL DEFAULT 'active', proxy_env TEXT,
                compose_file TEXT, service TEXT, ca_file TEXT
            );
            CREATE TABLE IF NOT EXISTS accounts (
                id INTEGER PRIMARY KEY, node TEXT NOT NULL REFERENCES nodes(name),
                username TEXT NOT NULL, email TEXT, password TEXT, token TEXT,
                status TEXT NOT NULL DEFAULT 'planned', registration_started INTEGER DEFAULT 0,
                date_of_birth TEXT, UNIQUE(node, username)
            );
            CREATE TABLE IF NOT EXISTS targets (
                id INTEGER PRIMARY KEY, handle TEXT UNIQUE NOT NULL
            );
            CREATE TABLE IF NOT EXISTS jobs (
                id INTEGER PRIMARY KEY, kind TEXT NOT NULL,
                account INTEGER NOT NULL REFERENCES accounts(id),
                target INTEGER NOT NULL DEFAULT 0,
                state TEXT NOT NULL DEFAULT 'queued', next_at REAL NOT NULL DEFAULT 0,
                failures INTEGER NOT NULL DEFAULT 0, checks INTEGER NOT NULL DEFAULT 0,
                remote_id TEXT, submitted INTEGER NOT NULL DEFAULT 0,
                message TEXT, updated REAL NOT NULL DEFAULT 0,
                UNIQUE(kind, account, target)
            );
            CREATE INDEX IF NOT EXISTS jobs_due ON jobs(state, next_at);
            CREATE TABLE IF NOT EXISTS events (
                id INTEGER PRIMARY KEY, at REAL NOT NULL, job INTEGER,
                state TEXT NOT NULL, message TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS batches (
                name TEXT PRIMARY KEY, config TEXT NOT NULL, account_ids TEXT NOT NULL
            );
        """)
        with self.transaction():
            if "ca_file" not in {row["name"] for row in self.rows("PRAGMA table_info(nodes)")}:
                self.db.execute("ALTER TABLE nodes ADD COLUMN ca_file TEXT")

    def close(self):
        self.db.close()

    @contextmanager
    def transaction(self):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
        except BaseException:
            self.db.rollback()
            raise
        else:
            self.db.commit()

    @contextmanager
    def worker_lock(self):
        with (self.directory / "worker.lock").open("a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise ValueError(
                    "A worker or account-management command is already running"
                ) from None
            try:
                yield
            finally:
                fcntl.flock(lock, fcntl.LOCK_UN)

    def seal(self, value) -> str:
        return self.cipher.encrypt(json.dumps(value).encode()).decode()

    def unseal(self, value):
        try:
            return json.loads(self.cipher.decrypt(value.encode())) if value else None
        except InvalidToken:
            raise ValueError(
                "Cannot decrypt credentials with this state's encryption key"
            ) from None

    def rows(self, sql, parameters=()):
        return [dict(row) for row in self.db.execute(sql, parameters)]

    def one(self, sql, parameters=()):
        row = self.db.execute(sql, parameters).fetchone()
        if row is None:
            raise ValueError("Record not found")
        return dict(row)

    def node(self, name):
        return self.one("SELECT * FROM nodes WHERE name=?", (name,))

    def account(self, account_id):
        return self.one("SELECT * FROM accounts WHERE id=?", (account_id,))

    def add_node(self, name, url, proxy_env=None, compose_file=None, service=None, ca_file=None):
        if not re.fullmatch(r"[a-z][a-z0-9_-]{0,31}", name):
            raise ValueError("Node name must be a short lowercase identifier")
        if proxy_env and not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", proxy_env):
            raise ValueError("Proxy setting must be the name of an environment variable")
        self.db.execute(
            "INSERT INTO nodes(name,url,proxy_env,compose_file,service,ca_file) VALUES(?,?,?,?,?,?)",
            (name, node_url(url), proxy_env, compose_file, service, ca_file),
        )

    def enqueue(self, kind, account, target=0):
        return self.db.execute(
            "INSERT OR IGNORE INTO jobs(kind,account,target) VALUES(?,?,?)",
            (kind, account, target),
        ).rowcount

    def create_accounts(
        self, nodes, count, prefix, email_template, date_of_birth=None, *, batch=None
    ):
        if count < 1 or not nodes or len(set(nodes)) != len(nodes):
            raise ValueError("Choose a positive count and distinct node names")
        if not re.fullmatch(r"[a-zA-Z0-9_]{1,20}", prefix):
            raise ValueError("Username prefix must contain 1–20 letters, digits, or underscores")
        for name in nodes:
            self.node(name)
        created = []
        next_numbers = dict.fromkeys(nodes, 1)
        with self.transaction():
            for index in range(count):
                name = nodes[index % len(nodes)]
                number = next_numbers[name]
                while True:
                    username = f"{prefix}{number:04d}"
                    if not self.rows(
                        "SELECT id FROM accounts WHERE node=? AND username=?", (name, username)
                    ):
                        break
                    number += 1
                next_numbers[name] = number + 1
                email = email_template.format(username=username, node=name, index=index + 1)
                if not re.fullmatch(r"[^\s@]+@[^\s@]+\.[^\s@]+", email):
                    raise ValueError("Email template must produce a valid email address")
                if self.rows("SELECT id FROM accounts WHERE node=? AND email=?", (name, email)):
                    raise ValueError("Email template produces duplicate emails on the same node")
                account_id = self.db.execute(
                    "INSERT INTO accounts(node,username,email,password,date_of_birth) VALUES(?,?,?,?,?)",
                    (name, username, email, self.seal(secrets.token_urlsafe(32)), date_of_birth),
                ).lastrowid
                self.enqueue("register", account_id)
                created.append(account_id)
            if batch:
                self.db.execute(
                    "INSERT INTO batches(name,config,account_ids) VALUES(?,?,?)",
                    (batch["name"], json.dumps(batch["config"]), json.dumps(created)),
                )
        return created

    def add_targets(self, values):
        handles = [target_handle(value) for value in values]
        with self.transaction():
            for handle in handles:
                self.db.execute("INSERT OR IGNORE INTO targets(handle) VALUES(?)", (handle,))
        return handles

    def queue_follows(self, account_ids=None, target_ids=None):
        accounts = account_ids or [row["id"] for row in self.rows("SELECT id FROM accounts")]
        targets = target_ids or [row["id"] for row in self.rows("SELECT id FROM targets")]
        count = 0
        with self.transaction():
            for account in accounts:
                self.account(account)
                for target in targets:
                    self.one("SELECT id FROM targets WHERE id=?", (target,))
                    count += self.enqueue("follow", account, target)
        return count

    def finish(self, job, state, message, next_at=0, **values):
        allowed = {"failures", "checks", "remote_id", "submitted"}
        if not set(values) <= allowed:
            raise ValueError("Invalid job fields")
        values.update(state=state, message=message, next_at=next_at, updated=time.time())
        with self.transaction():
            self.db.execute(
                "UPDATE jobs SET " + ",".join(f"{key}=?" for key in values) + " WHERE id=?",
                (*values.values(), job["id"]),
            )
            self.db.execute(
                "INSERT INTO events(at,job,state,message) VALUES(?,?,?,?)",
                (time.time(), job["id"], state, message),
            )

    def recover(self):
        for job in self.rows("SELECT * FROM jobs WHERE state='running'"):
            account = self.account(job["account"])
            if (
                job["kind"] == "register"
                and account["registration_started"]
                and not account["token"]
            ):
                self.finish(
                    job, "needs_review", "Registration interrupted; reconnect before retrying"
                )
                self.db.execute(
                    "UPDATE accounts SET status='needs_review' WHERE id=?", (account["id"],)
                )
            else:
                self.finish(job, "queued", "Recovered after worker interruption")

    def claim(self, now):
        with self.transaction():
            rows = self.rows(
                """SELECT j.* FROM jobs j JOIN accounts a ON a.id=j.account
                   JOIN nodes n ON n.name=a.node
                   WHERE j.state='queued' AND j.next_at<=? AND n.cooldown<=?
                   AND n.status='active' AND a.status NOT IN ('paused','needs_review')
                   AND (j.kind!='follow' OR a.status='active')
                   ORDER BY (j.kind='follow' AND j.submitted=1) DESC,j.next_at,j.id LIMIT 1""",
                (now, now),
            )
            if not rows:
                return None
            job = rows[0]
            self.db.execute("UPDATE jobs SET state='running' WHERE id=?", (job["id"],))
            return job
