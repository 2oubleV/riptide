# Hardening checklist for the Riptide VPS

Status: written for a later deployment. Nothing in `deploy/` has been run on a server; the
production compose file was only validated with `docker compose config`. Treat every command
below as a procedure to follow and verify, not as a record of something done.

Target: one small VPS (4 GB RAM, 40 GB disk, Debian or Ubuntu LTS), Docker Engine with the
Compose plugin, one public host name for the API.

## What is exposed

| Port | Who listens | Why |
|---|---|---|
| 22/tcp | sshd | administration, keys only |
| 80/tcp | Caddy | ACME challenge and redirect to HTTPS |
| 443/tcp, 443/udp | Caddy | the API over HTTPS (HTTP/2, HTTP/3) |

Nothing else. In `deploy/docker-compose.prod.yml` only the `caddy` service has a `ports:`
section. Redpanda (Kafka API 9092, schema registry 8081, admin 9644), ClickHouse (8123, 9000),
Flink (REST and UI 8081) and the gateway (8000) publish no port: they are reachable only from
containers on the internal Docker network.

Caddy sits on a separate `edge` network with the gateway alone. A compromised Caddy cannot
open a connection to the broker or to the database.

## 1. Firewall

Docker publishes ports with its own iptables rules, which are evaluated before `ufw`: a
published port is reachable even if `ufw` says deny. The protection is therefore, in order:

1. do not publish the port at all (this is what the compose file does);
2. the provider firewall (Hetzner Cloud Firewall, OVH Edge Network Firewall, and so on):
   allow inbound 22/tcp (ideally from your own address only), 80/tcp, 443/tcp, 443/udp, drop
   the rest;
3. `ufw` on the host as a third layer, for anything that is not Docker:

```sh
ufw default deny incoming
ufw default allow outgoing
ufw allow 22/tcp
ufw allow 80/tcp
ufw allow 443/tcp
ufw allow 443/udp
ufw enable
```

Verify from another machine, not from the VPS:

```sh
nmap -Pn -p 22,80,443,8081,8123,9000,9092,9644,8000 <vps address>
# expected: 22, 80, 443 open; everything else filtered or closed
```

And on the VPS, the list of listening sockets must show only sshd and docker-proxy on 80/443:

```sh
ss -tlnp
```

## 2. SSH and the host

- Key authentication only: `PasswordAuthentication no`, `PermitRootLogin no`, a dedicated
  sudo user. Reload sshd and test a second session before closing the first one.
- `unattended-upgrades` for security updates.
- `fail2ban` on sshd is optional once passwords are disabled.
- Do not add your user to the `docker` group on a shared machine: it is root equivalent.
- Add 2 GB of swap as a safety net. The stack is sized to fit without it (see "Memory" in
  `docs/DECISIONS.md`), but a short spike should slow the machine down, not trigger the OOM
  killer:

```sh
fallocate -l 2G /swapfile && chmod 600 /swapfile && mkswap /swapfile && swapon /swapfile
echo '/swapfile none swap sw 0 0' >> /etc/fstab
sysctl -w vm.swappiness=10
```

## 3. Containers

Every container runs as a non root user, with all Linux capabilities dropped
(`cap_drop: ALL`) and `no-new-privileges`.

| Service | User | Notes |
|---|---|---|
| redpanda, redpanda-init | 101 (redpanda) | image default |
| clickhouse | 101 (clickhouse) | set explicitly: the entrypoint would otherwise start as root, then drop |
| flink-jobmanager, flink-taskmanager, flink-supervisor | 9999 (flink) | image default; job submission and cancellation through the web UI are disabled |
| collector, gateway | 10001 | read only root filesystem, `/tmp` as tmpfs |
| caddy | 10002 | read only root filesystem; binds 80/443 through `net.ipv4.ip_unprivileged_port_start=0`, a sysctl scoped to its own network namespace |

Check after the first start:

```sh
docker compose -f deploy/docker-compose.prod.yml ps -q | xargs docker inspect \
  --format '{{.Name}} user={{.Config.User}} caps={{.HostConfig.CapDrop}} ro={{.HostConfig.ReadonlyRootfs}}'
docker compose -f deploy/docker-compose.prod.yml top
```

No container mounts the Docker socket, and none runs privileged.

Container logs are capped (`json-file`, 3 files of 10 MB per container) so that logs cannot
fill the disk.

## 4. Database access

ClickHouse has two accounts:

- `default`: administrator, used by the server itself for the schema and by you for
  maintenance. Password in `CLICKHOUSE_PASSWORD`. Never used by the gateway.
- `gateway`: used by the API. Defined in `pipeline/clickhouse/users.d/riptide.xml` with
  `readonly = 1`, `SELECT` on `riptide.*` only, 10 s per query, 50 000 rows per result.

The gateway itself only sends parameterised queries with capped limits
(`pipeline/gateway/db.py`); the read only account is the second line of defence if that code
is ever wrong. Verify it:

```sh
docker compose -f deploy/docker-compose.prod.yml exec clickhouse clickhouse-client \
  --user gateway --password "$CLICKHOUSE_GATEWAY_PASSWORD" \
  -q "INSERT INTO riptide.anomalies (exchange) VALUES ('x')"
# expected: Code: 497 ... gateway: Not enough privileges ... the grant INSERT(exchange) ON riptide.anomalies

docker compose -f deploy/docker-compose.prod.yml exec clickhouse clickhouse-client \
  --user gateway --password "$CLICKHOUSE_GATEWAY_PASSWORD" -q "SELECT count() FROM system.users"
# expected: Code: 497 ... gateway: Not enough privileges ... the grant SELECT ON system.users

docker compose -f deploy/docker-compose.prod.yml exec clickhouse clickhouse-client \
  --user gateway --password "$CLICKHOUSE_GATEWAY_PASSWORD" \
  -q "SELECT count() FROM riptide.trades SETTINGS max_execution_time = 1000"
# expected: Code: 164 ... Cannot modify 'max_execution_time' setting in readonly mode
```

These three refusals were observed on the local stack (same user definition, ClickHouse
26.8.74) on 2026-12-24; `DROP TABLE` is refused the same way.

Redpanda and Flink have no authentication in this setup. That is acceptable only because
they are not reachable from outside the Docker network: do not publish their ports. To look
at the Flink UI, use an SSH tunnel to the container address instead of opening a port:

```sh
ssh -L 8081:$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' \
  riptide-flink-jobmanager-1):8081 user@vps
```

## 5. Secrets and rotation

The whole project has two secrets, both ClickHouse passwords, both in `deploy/.env`:

```sh
cp deploy/.env.example deploy/.env && chmod 600 deploy/.env
openssl rand -hex 24   # once for CLICKHOUSE_PASSWORD, once for CLICKHOUSE_GATEWAY_PASSWORD
```

`deploy/.env` is ignored by git. The compose file refuses to start if a password is missing
(no default value in production).

There is nothing else to rotate: Riptide reads public market data without an account, so
there is no exchange API key, no token and no wallet. TLS certificates are issued and renewed
by Caddy on its own.

To rotate a database password:

1. Change the value in `deploy/.env`.
2. `docker compose --env-file deploy/.env -f deploy/docker-compose.prod.yml up -d clickhouse gateway`
   (both containers are recreated with the new value; the `gateway` password is read from the
   environment by `users.d/riptide.xml`, the `default` one by the image entrypoint).
3. Check `curl -fsS https://$API_DOMAIN/health`.

The API is unavailable for the few seconds ClickHouse takes to restart. Ingestion resumes
where it stopped: the Kafka engine consumers continue from their committed offsets.

## 6. The API surface

- Read only: Caddy answers 405 to anything but GET, HEAD and OPTIONS; the application only
  defines GET routes.
- CORS: only the origin in `CORS_ORIGIN` may call the API from a browser.
- Rate limit: 240 requests per minute per client address, at most 4 concurrent `/stream`
  connections per address and 100 in total (`pipeline/gateway/config.py`). This is basic
  protection for a demo, not a defence against a distributed flood: use the provider's DDoS
  protection for that.
- Error responses never contain a query, a host name or a stack trace.
- The interactive documentation routes (`/docs`, `/redoc`, `/openapi.json`) are answered
  with 404 by Caddy; the contract is `docs/API.md`.

## 7. Disk

40 GB is enough by construction, not by luck:

- Redpanda topics have both a time and a size retention (`infra/redpanda-init.sh`): at most
  about 6 GiB in total, usually far less.
- ClickHouse tables have a TTL (raw trades 7 days, 1 s candles 2 days, 1 min candles 1 year,
  see `pipeline/clickhouse/initdb/01_schema.sql`); measured bytes per row are in
  `docs/DECISIONS.md`.
- Flink keeps 2 checkpoints of a few hundred kilobytes.
- Container logs are capped (see above).

Watch it anyway: `df -h /var/lib/docker` and `docker system df`.

## 8. Updates and recovery

- Image versions are pinned in the compose files. To update: change the tag, read the
  release notes, run `make demo` locally (it replays the capture and compares the result with
  the reference), then `up -d` on the server.
- After a host reboot every service restarts (`restart: unless-stopped`) and the
  `flink-supervisor` service resubmits the job from the latest retained checkpoint.
- Backups: none are needed for correctness. The data is public and the pipeline rebuilds its
  state from the exchanges. Losing the disk loses the history (the 1 min candles are the only
  long lived table); if that history matters to you, snapshot the `clickhouse-data` volume.

## 9. Not covered

- No web application firewall, no intrusion detection, no central log shipping.
- Redpanda and Flink without authentication or TLS on the internal network: fine on a single
  host, not acceptable if the stack is ever split across machines.
- Single node everywhere: a host failure is an outage. That is the trade made for a 4 GB VPS.
