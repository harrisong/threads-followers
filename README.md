# FediFollow

A Python CLI for running separate Mastodon nodes on one machine, keeping an account inventory, and queuing follows of federation-enabled Threads profiles.

**These are fediverse follows. They do not increase the regular Threads follower count.** Threads must have fediverse sharing enabled for each target, and the servers must be able to federate with each other. A Threads web URL normally resolves to a federation handle such as `username@threads.net`.

## What is implemented

- Multi-node Docker Compose generation: a separate Mastodon web process, streaming process, Sidekiq worker, PostgreSQL database, Redis, and persistent media storage per node; one shared Caddy HTTPS entry point.
- Choose an account count and distribute registrations across selected nodes.
- Encrypted account passwords, OAuth application credentials, and user tokens in a SQLite registry.
- Import existing accounts or reconnect through OAuth with PKCE.
- Target lists and deduplicated account/target follow jobs.
- Durable cooldowns, exponential backoff with jitter, node/account pausing, and an event history.
- Follow acceptance checks rather than treating a successful HTTP POST as remote acceptance.
- Local administrative email confirmation and approval using Mastodon's `tootctl`.

The manager sends REST requests to your Mastodon nodes. **Mastodon's Sidekiq workers send the ActivityPub traffic to Threads.** The two queues have different jobs: the manager tracks account operations and follow acceptance; Mastodon retries federation delivery.

## Local hosting

Use `fedifollow doctor` to check Docker availability, memory, and disk space. Keep machine-specific account inventories and deployment notes in `LOCAL_SETUP.md`, which is excluded from Git.

Start with **one or two nodes** on a machine with about 16 GiB of RAM. Each generated node has memory limits totaling about 4.25 GiB, plus the shared proxy. Real use depends on the amount of federated content and media collected.

## 1. Install and check

Requires Python 3.12+, [uv](https://docs.astral.sh/uv/), Docker Engine, and Docker Compose 2.30+ (for literal/raw environment files).

```bash
uv sync --locked
uv run fedifollow doctor
```

In Docker Desktop on Windows:

1. Enable **Use the WSL 2 based engine**.
2. Under **Settings → Resources → WSL Integration**, enable this Linux distribution.
3. Apply/restart, then run `docker info` from this terminal.

## 2. Public networking

For live federation, provide:

- A distinct, stable public domain or subdomain per node, e.g. `social1.yourdomain.tld` and `social2.yourdomain.tld`.
- DNS A/AAAA records pointing to this machine's reachable public address.
- Inbound TCP ports 80 and 443 reaching the shared Caddy container. Configure the router, Windows firewall, and WSL/Docker networking accordingly. Only publish an AAAA record if IPv6 ingress works too.
- An SMTP service for registration, account recovery, and administrative mail.

Caddy obtains HTTPS certificates automatically. The same machine and public IP can host multiple domains. Each node still has a separate ActivityPub identity and database. Keep the domain and its persistent storage stable across restarts.

If the internet connection uses CGNAT or blocks inbound traffic, direct port forwarding will not work: use a stable public ingress service or public host that forwards HTTPS to this machine. A VPN used only by the CLI does not provide incoming federation connectivity. The domains must also resolve and be reachable from inside the Mastodon containers.

## 3. Generate and start nodes

Replace the example domains with your domains:

```bash
uv run fedifollow nodes render \
  --domain social1.yourdomain.tld \
  --domain social2.yourdomain.tld
```

This writes `deploy/compose.yaml`, `deploy/Caddyfile`, `deploy/nodes.json`, unique secret files per node, and `deploy/smtp.env`. It also registers `node1` and `node2` in the CLI's local registry. Generation is offline and refuses to overwrite an existing deployment.

Edit `deploy/smtp.env` with the SMTP host and credentials. Set `SMTP_FROM_ADDRESS` there if your provider requires a particular verified sender; otherwise each node uses `notifications@its-domain`.

For an initial trial, add `--mailpit` to `nodes render` to capture email at `http://localhost:8025` instead of configuring external SMTP. The inbox is bound to localhost. To run an entirely local trial, use `nodes render --local`: it creates one node at `https://localhost`, uses a local certificate authority, and isolates the container network from the internet. The CLI trusts that deployment's exported CA after `nodes start`; browser trust requires importing `deploy/caddy-root.crt`. This local-only mode cannot federate with Threads.

For generated nodes whose public HTTPS is not ready yet, `worker --via-docker --once` runs the same jobs through the node's loopback API inside its container. It requires local Docker access and does not expose a plaintext API port. Credentials are passed through process stdin. This is useful for testing registration, captured email, and follows between accounts on your own node before port forwarding is ready.

```bash
uv run fedifollow nodes start
docker compose -f deploy/compose.yaml ps
docker compose -f deploy/compose.yaml logs --tail 100 node1-web node1-sidekiq caddy
```

`nodes start` pulls images, starts databases and Redis, runs database preparation, sets registration approval mode, and starts all services. It needs working Docker, DNS, ingress, and SMTP. The default Mastodon image is pinned to `v5.0.1`; `nodes render --version` can select a different release, but review its deployment and API changes first.

Create an owner account for each node's administrative UI, using an email you control:

```bash
docker compose -f deploy/compose.yaml exec node1-web \
  bin/tootctl accounts create admin --email owner@yourdomain.tld \
  --confirmed --approve --role Owner
```

Repeat for `node2-web`. `tootctl` displays the generated owner's password.

## 4. Create and activate accounts

```bash
uv run fedifollow accounts create \
  --nodes node1 node2 \
  --count 4 \
  --prefix reader \
  --email-template 'operator+{node}-{username}@yourdomain.tld'

uv run fedifollow worker --once
uv run fedifollow accounts list
```

This queues exactly four new registrations, round-robin across the nodes. Every account needs a distinct email **on its own node**. Use a mailbox or catch-all you control; plus addressing depends on your email service. `{username}`, `{node}`, and `{index}` are supported. Repeating `accounts create` requests additional accounts, whereas restarting the worker resumes existing jobs.

The registration request accepts your nodes' rules through the API's required `agreement` field. Supply `--date-of-birth YYYY-MM-DD` if your configured server requires it.

After registration, either confirm email and approve the accounts in Mastodon, or confirm the manager's local accounts administratively:

```bash
uv run fedifollow accounts confirm-local --all
uv run fedifollow worker --once
```

`confirm-local` can also take one account ID. It only operates on generated local nodes and the manager's stored accounts. The verification job checks credentials, labels each managed profile as automated, and activates it for follow jobs. If you confirm manually, run `accounts resume ACCOUNT_ID` to schedule verification again.

Account management commands that modify remote credentials take the same exclusive lock as the worker. Stop a continuously running worker before confirming or reconnecting accounts. `--once` is convenient during onboarding; it processes currently runnable work and exits, retaining jobs whose cooldowns are still in the future.

**API version detail:** Mastodon 5.0 deprecated `POST /api/v1/accounts` in favor of OAuth signup, but the pinned 5.0.1 release still implements it. Automatic batch registration uses that endpoint. If a future release removes it, create accounts on the node and import/reconnect them; the tool does not pretend unsupported registration succeeded.

### Large batches on your own local node

The local administrator provisioner creates confirmed, approved automated accounts and scoped OAuth tokens inside a generated Mastodon node. Passwords and tokens are stored encrypted in the same registry. It checks existing account ownership before resuming interrupted work and validates a pilot account before processing the remaining batch. This path uses Mastodon's server-side models and is intended for the pinned Mastodon release on a node you operate.

```bash
uv run python ops/provision_local_batch.py \
  --batch my-follow-batch --node node1 --count 1000 --prefix reader \
  --target target_account@threads.net

uv run fedifollow batches list
uv run fedifollow batches status my-follow-batch
```

The named batch and its exact account IDs are committed together. **Rerunning the same command resumes that batch, without creating another 1,000 accounts.** Use a different batch name for an additional set. A reused name with changed parameters is rejected. Email addresses default to `{username}@your-node-domain`; `--email-template` can override this.

The provisioner pauses the existing systemd worker while assigning credentials and restarts it afterward. Follow jobs target only the requested profile. They pass through the regular paced REST queue with cooldowns and retry handling. Due acceptance checks are prioritized so large batches do not leave already-confirmed follows waiting behind all the new submissions. Account creation and confirmed following have separate counts in `batches status`.

### Existing accounts and recovery

For an existing server:

```bash
uv run fedifollow nodes add existing https://social.yourdomain.tld
read -rs MASTODON_TOKEN
export MASTODON_TOKEN
uv run fedifollow accounts import --node existing --username reader \
  --token-env MASTODON_TOKEN
unset MASTODON_TOKEN
```

The user token needs `read:accounts read:search read:follows write:accounts write:follows`. The tool checks its username before saving it. Run the worker to complete profile verification.

For a stored account whose registration timed out or whose token was revoked:

```bash
uv run fedifollow accounts credentials ACCOUNT_ID
uv run fedifollow accounts connect ACCOUNT_ID
```

The first command shows the originally generated password only in an interactive terminal. The second displays an OAuth authorization URL and accepts the resulting code without echoing it. For an unconfirmed local account, use `accounts confirm-local ACCOUNT_ID` first. If a registration's outcome is unknown, check whether the account exists before reconnecting; the worker will not blindly create it again.

## 5. Targets and follows

```bash
uv run fedifollow targets add @target_one@threads.net https://www.threads.com/@target_two
uv run fedifollow targets list
uv run fedifollow queue follow
uv run fedifollow worker
```

`targets add --file targets.txt` reads one handle or profile URL per line, ignoring blank lines and `#` comments. Bare usernames default to `threads.net`; full fediverse handles can target other domains too. Only an exact resolved handle is used for a follow.

`queue follow` queues every registered account × target pair once. Accounts still awaiting activation are retained in the queue. Use `--accounts 1 2 --targets 1` to select a subset. Accounts created or targets added later need another `queue follow` to add their pairs.

```bash
uv run fedifollow status
uv run fedifollow queue list
uv run fedifollow queue events
uv run fedifollow nodes pause node1
uv run fedifollow nodes resume node1
```

## Queue behavior

| Situation | Behavior |
|---|---|
| HTTP 429 | Preserve job and cool down the entire node; respect `Retry-After` and `X-RateLimit-Reset`. Rate-limit waiting does not exhaust retries. |
| Remaining quota is zero on a successful response | Save a node-wide cooldown before the next REST request. |
| Network error or 5xx | Exponential backoff with jitter; stop after eight transient failures. |
| Uncertain account creation | Stop in `needs_review`; recover with OAuth or token import. No automatic registration replay. |
| HTTP 401/403 | Pause the account; registration authorization failures also pause its node. |
| Profile missing, not federating, moved, or unavailable | Stop that pair as `unavailable`; do not follow a similar search result. |
| Account/domain block | Stop that pair as `blocked`. |
| Follow POST accepted locally | Save submission, then check the relationship after a delay. Do not count the POST response as remote acceptance. |
| Follow request remains pending | Check every ten minutes, then retain as `awaiting_remote` after 144 checks. Mastodon manages delivery retries. |
| Worker restarts | Recover in-flight idempotent jobs; hold uncertain registration attempts for reconciliation. |

After resolving the cause of a stopped job, `queue retry JOB_ID` explicitly requeues it. For authorization problems on existing accounts, use `accounts resume ACCOUNT_ID` to verify the account again, and `nodes resume NODE_NAME` if needed. For a rejected registration, fix the server's registration settings, retry its registration job, and resume the node. Resuming a node preserves its existing cooldown. Rechecking an `awaiting_remote` job does not send a new follow request.

The CLI cannot see every error inside Mastodon's federation delivery queue. Inspect the relevant `nodeN-sidekiq` logs and Mastodon administration UI when a remote follow remains pending. A `done` job means Mastodon's relationship lookup reported `following`, not an independently verified change to Threads' UI or follower counts.

For Mastodon 5 / Threads interoperability, check whether Threads receives HTTP 401 while fetching your public ActivityPub actor documents. On this deployment, Mastodon's default **For profiles and private content** authentication mode caused that failure. Selecting the supported **For private content only** mode (`authorized_fetch = 'none'`) allowed public actor/key discovery and the Threads follows completed. This is a Mastodon server setting; private-content authorization still applies.

### Network routing

`nodes add NAME URL --proxy-env VARIABLE` supports a fixed HTTP proxy for the CLI-to-node connection. HTTPS certificate verification remains enabled. Account credentials stay attached to their original node. Threads-facing federation traffic originates in each node's Sidekiq container, so its routing is configured at the Mastodon host/network layer. Switching the CLI's proxy does not clear remote account or domain restrictions.

## Persistence and operation

- Registry: `.fedifollow/state.sqlite3`; override with `--state PATH` (before the subcommand) or `FEDIFOLLOW_STATE`.
- Credentials: encrypted with Fernet. The local key is `.fedifollow/key`, protected by owner-only permissions. This protects a database copied without the key, not a compromised OS account.
- Keep the entire state directory, generated deployment files, PostgreSQL volumes, Redis volumes, media, and Caddy certificate storage in backups. Database and key must be restored together. Stop the worker before copying its state directory.
- Containers restart with Docker. Start `uv run fedifollow worker` again after a host/session restart; the queue itself survives.
- For a paused deployment, `docker compose -f deploy/compose.yaml stop` preserves storage. Keep the node domains and secrets stable when restarting.

For a continuously running worker, `ops/fedifollow-worker.service` is a systemd user service. It assumes the project is at `~/threads-followers` and uses that directory's virtual environment and state. Install it with `systemctl --user enable --now "$PWD/ops/fedifollow-worker.service"`. Use `systemctl --user stop fedifollow-worker` before account confirmation, OAuth reconnection, or a separate manual worker run, then `systemctl --user start fedifollow-worker` afterward.

## Keeping credentials out of Git

`.gitignore` excludes the account database and encryption key, generated deployments, environment files, private keys, backups, logs, and machine-specific setup notes. Commit source code and documentation; keep live credentials in the local runtime directories.

Install the repository's local pre-commit check:

```bash
uv sync --dev --locked
git config core.hooksPath .githooks
```

Before every commit, the hook audits **Git's index**, including files whose working-tree contents have changed since staging. It rejects force-added ignored files, scans staged content with `detect-secrets`, and compares it with known local runtime credentials in memory. Credential values are redacted from reports, and network verification is disabled. Synthetic test fixtures can use narrowly scoped `pragma: allowlist secret` comments; matching a live local credential still blocks the commit.

Audit working files before staging, then check the index after staging:

```bash
uv run --locked --group dev python ops/check_secrets.py --working-tree
uv run --locked --group dev python ops/check_secrets.py
```

## Development and verification

```bash
uv sync --dev --locked
uv run pytest -q
uv run ruff check .
uv run ruff format --check .
```

Tests exercise the real SQLite scheduler against mocked HTTP responses, including uncertain registration, cooldowns, blocked follows, credential failures, exact target matching, remote acceptance, duplicate scheduling, and restart persistence. Deployment tests validate generated service/storage separation and unique secrets. A generated two-node deployment also passed `docker.exe compose config --quiet` validation using the installed Windows Compose CLI. Live container startup and end-to-end Threads federation still require Docker integration, domains, and networking to be configured.

References: [Threads federation](https://help.instagram.com/760878905943039/), [separate follower counts](https://help.instagram.com/1414274879323976/), [Mastodon account API](https://docs.joinmastodon.org/methods/accounts/), [rate limits](https://docs.joinmastodon.org/api/rate-limits/), [administrative CLI](https://docs.joinmastodon.org/admin/tootctl/).
