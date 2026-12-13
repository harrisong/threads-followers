import base64
import json
import os
import re
import secrets
import shutil
import subprocess
from pathlib import Path

import yaml
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from .store import domain_name

DEFAULT_VERSION = "v5.0.1"


def write_private(path, text):
    with path.open("x") as stream:
        os.chmod(path, 0o600)
        stream.write(text)


def render(directory, domains, version=DEFAULT_VERSION, local=False, mailpit=False):
    mailpit = mailpit or local
    domains = [domain_name(domain) for domain in domains]
    if not domains or len(domains) != len(set(domains)):
        raise ValueError("Supply at least one domain; each node needs a distinct domain")
    if local and domains != ["localhost"]:
        raise ValueError("Local trials use one node at https://localhost")
    if not re.fullmatch(r"v\d+\.\d+\.\d+(?:[.-][A-Za-z0-9.-]+)?", version):
        raise ValueError("Supply a pinned Mastodon release, for example v5.0.1")
    directory = Path(directory).resolve()
    if directory.exists():
        raise ValueError("Deployment output already exists; choose a new directory")
    directory.mkdir(parents=True, mode=0o700)
    services = {}
    volumes = {"caddy_data": {}, "caddy_config": {}}
    networks = {"edge": {"internal": True} if local else {}}
    sites = []
    manifest = {"version": version, "local": local, "mailpit": mailpit, "nodes": []}
    for number, domain in enumerate(domains, 1):
        name = f"node{number}"
        db_name, redis_name = f"{name}-db", f"{name}-redis"
        web, streaming, sidekiq = f"{name}-web", f"{name}-streaming", f"{name}-sidekiq"
        network = f"{name}-private"
        networks[network] = {"internal": True}
        password = secrets.token_urlsafe(32)
        vapid = ec.generate_private_key(ec.SECP256R1())

        def b64(value):
            return base64.urlsafe_b64encode(value).decode().rstrip("=")

        env = {
            "LOCAL_DOMAIN": domain,
            "RAILS_ENV": "production",
            "NODE_ENV": "production",
            "RAILS_SERVE_STATIC_FILES": "true",
            "REDIS_HOST": redis_name,
            "REDIS_PORT": "6379",
            "DB_HOST": db_name,
            "DB_USER": "mastodon",
            "DB_NAME": "mastodon_production",
            "DB_PASS": password,
            "DB_PORT": "5432",
            "ES_ENABLED": "false",
            "S3_ENABLED": "false",
            "SECRET_KEY_BASE": secrets.token_hex(64),
            "ACTIVE_RECORD_ENCRYPTION_DETERMINISTIC_KEY": secrets.token_urlsafe(24),
            "ACTIVE_RECORD_ENCRYPTION_KEY_DERIVATION_SALT": secrets.token_urlsafe(24),
            "ACTIVE_RECORD_ENCRYPTION_PRIMARY_KEY": secrets.token_urlsafe(24),
            "VAPID_PRIVATE_KEY": b64(vapid.private_numbers().private_value.to_bytes(32, "big")),
            "VAPID_PUBLIC_KEY": b64(
                vapid.public_key().public_bytes(Encoding.X962, PublicFormat.UncompressedPoint)
            ),
            "SMTP_FROM_ADDRESS": f"notifications@{domain}",
            "WEB_CONCURRENCY": "1",
            "MAX_THREADS": "5",
            "DB_POOL": "10",
            "STREAMING_CLUSTER_NUM": "1",
        }
        if local:
            env["LIMITED_FEDERATION_MODE"] = "true"
        write_private(
            directory / f"{name}.env", "".join(f"{key}={value}\n" for key, value in env.items())
        )
        write_private(
            directory / f"{name}-db.env",
            (
                "POSTGRES_USER=mastodon\nPOSTGRES_DB=mastodon_production\n"
                f"POSTGRES_PASSWORD={password}\n"
            ),
        )
        for volume in (f"{name}_postgres", f"{name}_redis", f"{name}_media"):
            volumes[volume] = {}
        services[db_name] = {
            "image": "postgres:16-alpine",
            "restart": "unless-stopped",
            "mem_limit": "768m",
            "env_file": [{"path": f"./{name}-db.env", "format": "raw"}],
            "networks": [network],
            "volumes": [f"{name}_postgres:/var/lib/postgresql/data"],
            "healthcheck": {
                "test": ["CMD", "pg_isready", "-U", "mastodon", "-d", "mastodon_production"],
                "interval": "10s",
                "timeout": "5s",
                "retries": 10,
            },
        }
        services[redis_name] = {
            "image": "redis:7-alpine",
            "restart": "unless-stopped",
            "mem_limit": "256m",
            "command": ["redis-server", "--appendonly", "yes"],
            "networks": [network],
            "volumes": [f"{name}_redis:/data"],
            "healthcheck": {
                "test": ["CMD", "redis-cli", "ping"],
                "interval": "10s",
                "timeout": "5s",
                "retries": 10,
            },
        }
        shared = {
            "image": f"ghcr.io/mastodon/mastodon:{version}",
            "restart": "unless-stopped",
            "env_file": [
                {"path": f"./{name}.env", "format": "raw"},
                {"path": "./smtp.env", "format": "raw"},
            ],
            "networks": ["edge", network],
            "depends_on": {
                db_name: {"condition": "service_healthy"},
                redis_name: {"condition": "service_healthy"},
            },
            "volumes": [f"{name}_media:/mastodon/public/system"],
        }
        services[web] = {
            **shared,
            "command": ["bundle", "exec", "puma", "-C", "config/puma.rb"],
            "mem_limit": "1536m",
            "healthcheck": {
                "test": ["CMD", "curl", "-fsS", "http://localhost:3000/health"],
                "interval": "30s",
                "timeout": "10s",
                "retries": 5,
                "start_period": "120s",
            },
        }
        services[sidekiq] = {
            **shared,
            "command": ["bundle", "exec", "sidekiq", "-c", "5"],
            "mem_limit": "1536m",
        }
        services[streaming] = {
            **{key: value for key, value in shared.items() if key != "volumes"},
            "image": f"ghcr.io/mastodon/mastodon-streaming:{version}",
            "command": ["node", "./streaming/index.js"],
            "mem_limit": "256m",
        }
        site = "https://localhost" if local else domain
        tls = "    tls internal\n" if local else ""
        sites.append(f"""{site} {{
{tls}\
    encode zstd gzip
    handle /api/v1/streaming* {{
        reverse_proxy {streaming}:4000
    }}
    handle {{
        reverse_proxy {web}:3000
    }}
}}
""")
        manifest["nodes"].append({"name": name, "domain": domain, "service": web})
    services["caddy"] = {
        "image": "caddy:2-alpine",
        "restart": "unless-stopped",
        "mem_limit": "256m",
        "ports": ["127.0.0.1:80:80", "127.0.0.1:443:443"]
        if local
        else ["80:80", "443:443", "443:443/udp"],
        "networks": ["edge"],
        "volumes": [
            "./Caddyfile:/etc/caddy/Caddyfile:ro",
            "caddy_data:/data",
            "caddy_config:/config",
        ],
    }
    if mailpit:
        volumes["mailpit_data"] = {}
        services["mailpit"] = {
            "image": "axllent/mailpit:latest",
            "restart": "unless-stopped",
            "mem_limit": "128m",
            "networks": ["edge"],
            "ports": ["127.0.0.1:8025:8025"],
            "volumes": ["mailpit_data:/data"],
            "environment": {"MP_DATABASE": "/data/mailpit.db"},
        }
    if local:
        services["caddy"]["healthcheck"] = {
            "test": [
                "CMD-SHELL",
                "test -s /data/caddy/pki/authorities/local/root.crt && wget -q -O /dev/null http://localhost:2019/config/",
            ],
            "interval": "5s",
            "timeout": "5s",
            "retries": 20,
        }
    write_private(
        directory / "compose.yaml",
        yaml.safe_dump(
            {
                "name": "fedifollow",
                "services": services,
                "networks": networks,
                "volumes": volumes,
            },
            sort_keys=False,
        ),
    )
    write_private(directory / "Caddyfile", "\n".join(sites))
    write_private(directory / "nodes.json", json.dumps(manifest, indent=2) + "\n")
    write_private(
        directory / "smtp.env",
        """# Local email is captured by Mailpit at http://localhost:8025.
SMTP_SERVER=mailpit
SMTP_PORT=1025
SMTP_AUTH_METHOD=none
SMTP_ENABLE_STARTTLS_AUTO=false
"""
        if mailpit
        else """# Fill in the SMTP service used by these nodes. Values are literal (Compose raw format).
SMTP_SERVER=
SMTP_PORT=587
SMTP_LOGIN=
SMTP_PASSWORD=
SMTP_AUTH_METHOD=plain
SMTP_ENABLE_STARTTLS_AUTO=true
# Optionally override SMTP_FROM_ADDRESS here with an address your provider allows.
""",
    )
    return manifest


def compose(directory, *arguments, capture=False):
    result = subprocess.run(
        ["docker", "compose", "-f", str(Path(directory).resolve() / "compose.yaml"), *arguments],
        check=False,
        capture_output=capture,
        text=True,
    )
    if result.returncode:
        raise ValueError(
            "Docker Compose command failed; check Docker Desktop WSL integration and service logs"
        )
    return result


def start(directory):
    directory = Path(directory)
    manifest = json.loads((directory / "nodes.json").read_text())
    smtp = (directory / "smtp.env").read_text()
    if not re.search(r"^SMTP_SERVER=\S+", smtp, re.MULTILINE):
        raise ValueError("Set SMTP_SERVER and credentials in the deployment's smtp.env first")
    for node in manifest["nodes"]:
        domain = node["domain"]
        if not manifest.get("local") and (
            domain == "localhost"
            or domain.endswith((".example", ".test", ".invalid", ".localhost"))
            or domain in ("example.com", "example.net", "example.org")
            or any(
                domain.endswith("." + item)
                for item in ("example.com", "example.net", "example.org")
            )
        ):
            raise ValueError(
                "Replace example domains with public domains before starting federation nodes"
            )
    compose(directory, "pull")
    infrastructure = [
        f"{node['name']}-{service}" for node in manifest["nodes"] for service in ("db", "redis")
    ]
    if manifest.get("mailpit"):
        infrastructure.append("mailpit")
    compose(directory, "up", "-d", "--wait", *infrastructure)
    for node in manifest["nodes"]:
        compose(directory, "run", "--rm", node["service"], "bundle", "exec", "rails", "db:prepare")
        # Approval mode allows API creation without admitting arbitrary active users.
        compose(
            directory,
            "run",
            "--rm",
            node["service"],
            "bin/tootctl",
            "settings",
            "registrations",
            "approved",
        )
    compose(directory, "up", "-d", "--wait", "--wait-timeout", "240")
    if manifest.get("local"):
        certificate = directory.resolve() / "caddy-root.crt"
        compose(
            directory, "cp", "caddy:/data/caddy/pki/authorities/local/root.crt", str(certificate)
        )
        certificate.chmod(0o600)


def doctor():
    memory = {}
    meminfo = Path("/proc/meminfo")
    if meminfo.exists():
        memory = dict(line.split(":", 1) for line in meminfo.read_text().splitlines())
    result = {
        "available_ram_gib": round(int(memory.get("MemAvailable", "0 kB").split()[0]) / 1024**2, 1),
        "free_disk_gib": round(shutil.disk_usage(".").free / 1024**3, 1),
        "docker_ready": False,
    }
    try:
        docker = subprocess.run(
            ["docker", "info"], check=False, capture_output=True, text=True, timeout=15
        )
        result["docker_ready"] = docker.returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        pass
    if not result["docker_ready"]:
        result["action"] = (
            "Start Docker Desktop and enable Settings > Resources > WSL Integration for this distro"
        )
    return result
