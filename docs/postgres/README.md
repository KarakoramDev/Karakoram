<!-- SPDX-License-Identifier: Apache-2.0 -->
<!-- Copyright 2026 The Karakoram Authors -->
# PostgreSQL

Karakoram operates native [Percona PostgreSQL](https://www.percona.com/postgresql/software) on provider-managed runtimes and per-member persistent volumes. This brief guide describes the implemented interface, not deployment acceptance or an availability guarantee.

Opt-in [cluster data MCP](../data-mcp.md) uses a private [pgEdge](https://www.pgedge.com/) companion and dedicated `kk_mcp_ro`/`kk_mcp_rw` roles. Configure database/schema scope; the companion connects to the first selected database (default `postgres`). Review the guide's PUBLIC-grant caveat before treating scope as isolation.

## At a glance

| Setting | Value |
| --- | --- |
| Engine driver | `postgres` |
| Versions | 16.14.1, 16.15.1; 17.10.1, **17.11.1** (default); 18.4.1, 18.6.1 |
| Topology | `single`: one member; `ha`: three or five with Patroni; [`distributed`](distributed.md): Citus coordinator + worker groups, gated by artifact availability |
| Presets | `dev`: single; `prod`: three-member HA; both include one ProxySQL replica |
| Data defaults / minima | Shared 1 CPU, 2 GiB RAM, 5 GB data disk / 1 GiB RAM and 5 GB disk |
| Client service | ProxySQL 3.0.11; `components.extra.proxy`, default 1, enabled range 1–5; zero only with single-member topology/groups; [count/resource changes](operations.md#agent-rollout-and-maintenance-windows) are serving-preserving only with an explicit backend guarantee |
| TLS | `requireTLS`, `selfSigned` by default |
| Recovery | pgBackRest `full` / `diff` / `incr`, opt-in PITR; [backups](backups.md) |
| Platform features | [PostGIS, pgvector and TimescaleDB profiles](profiles.md); [consumer bindings](bindings.md); [distributed Citus](distributed.md); see [release status/provider availability](../providers.md#engine-availability) |

Inspect the running catalog with `karactl providers get postgres -o json`; versions are pinned to exact Percona packages. A Percona product version such as 17.11.1 differs from PostgreSQL's reported 17.11 patch version. Each HA data member has its own volume containing PostgreSQL, [etcd](https://etcd.io/) and runtime state. Member names use `<cluster>p<index>`; the proxy service is `<cluster>px`. Indexes are monotonic. Separate members do not guarantee separate hosts; see [failure domains](../limitations.md).

The exact server package remains the APT candidate throughout subsequent profile
and dependency installation, with a separate preference per PostgreSQL major.
Adding a profile must not silently upgrade the server. Member status reads the
running server's Percona product release through SQL, rather than echoing the
assigned version; an unavailable version observation is empty.

The member agent supervises PostgreSQL and [ProxySQL](https://proxysql.com/). Preparation suppresses distribution-managed daemons; on [systemd](https://systemd.io/) runtimes it also stops and masks the packaged ProxySQL unit so it cannot compete for the agent's listeners. Runtimes without systemd skip that unit-management step.
The pinned Percona repository-bootstrap package is downloaded, SHA-256 verified
and installed in one privileged shell inside a fresh root-owned private staging
directory. Cleanup removes that directory on exit; installation never consumes a
package from a fixed pathname writable by the runtime user.

## Encryption at rest

New PostgreSQL **17 / 18.6.1** clusters support `spec.encryption` for single, HA and
distributed/Citus topologies; PostgreSQL 16 and unqualified PostgreSQL 18 releases reject it. `pg_tde` encrypts user
tables/indexes/TOAST and WAL, but system catalogs (including `pg_statistic` value
samples) and executor spill files in `pgsql_tmp` remain plaintext. Replicas use
`pg_tde_basebackup --wal-method=fetch`, with a temporary replication slot retaining the primary's original encrypted WAL. Encrypted clusters pin pgBackRest **2.60.0**
and disable its page-checksum validation (`checksum-page=n`); PostgreSQL still
verifies checksums on read after decryption.

Encrypted 18.6.1 preparation additionally pins `percona-pg-tde18` and
`percona-pg-tde18-client` to **1:2.2.2-1.noble** (extension SQL **2.2**); the server package alone does
not install them. Native bootstrap, replica seeding/promotion, restore and
slot/archive recovery are qualified on 17.11.1 and 18.6.1.

For encrypted clusters, `max_slot_wal_keep_size` defaults to 20% of the member's
data volume (minimum 1 GiB), recomputed after disk resize; explicit parameters
override it. Replicas exceeding the cap recover from the WAL archive and
resume streaming; Patroni reconciles lost managed physical slots.

**KMS loss permanently loses the cluster and every backup.** See the
[encryption guide](../encryption.md) for creation, manual restart/unlock,
rotation and logical migration, and [encrypted backups](backups.md#encryption-at-rest).

Encrypted initialization first runs a private socket-only postmaster, installs
`pg_tde` in `postgres`, `template1` and `template0`, creates principal keys and
stops it. The first public start already encrypts WAL; bootstrap WAL contains
catalog/key setup only, not user data. New databases inherit `tde_heap`, and
`pg_tde.enforce_encryption` rejects plain heap tables.

Bootstrap failures expose only allowlisted stage, fixed category/message,
SQLSTATE, severity and trusted local origin through member bootstrap conditions
and operation messages. Native message text and raw stderr/log tails are never
published; classification deletes raw output and retains only a sanitized record.
Success deletes all bootstrap output.

Cleanup is replayed by status/apply after receipt publication, so an interrupted
cleanup cannot leave raw bootstrap output permanently retained. Bootstrap input
replacement and evidence invalidation share the native wrapper's lock; a busy
wrapper makes configuration apply retry without altering its active attempt.

Missing required `pg_tde` functions proven by PostgreSQL's structured local `42883`
diagnostic fail the operation; transient
and unknown failures keep retrying visibly. Physical recovery invalidates local
bootstrap diagnostics even when that recovery fails. See
[initialization diagnostics](../encryption.md#postgresql-and-supabase).

Replica seed failures share this bootstrap allowlist and condition family.
Metadata-session, base-backup, fetched-WAL-proof and missing-native-key-metadata
categories remain retryable and never include native error text. A base backup
whose required WAL was removed fails closed with the distinct retryable
`required-wal-removed` category; it cannot publish seed completion receipts.
The wrapper classifies this privately and emits only a fixed marker, never the
native WAL filename or error message. Raw seed output
is captured only in a private `/dev/shm` directory and deleted on success/failure,
not emitted to supervisor logs. During the restore fence, metadata sessions use
the replication CIDR rule with SCRAM and `clientcert=verify-ca`; the wrapper
presents the member certificate, key and CA. Outside the fence normal client
admission applies. Deterministic local-bootstrap diagnostics retain precedence.

Major-version upgrades of encrypted clusters are refused in v0.5.0 with
`major-version upgrade of encrypted clusters is not supported in this release; restore a logical copy into a new encrypted cluster`.
Minor upgrades work. The native fetched backup copies encrypted `pg_tde` key
metadata and WAL together; the agent verifies the source metadata manifest after
extraction rather than precreating the destination directory. Principal-key
rotation waits for running backups/seeding because these operations are serialized.

## Dependency package rollouts

Changing a control-plane APT pin does not update an existing member in place.
The pin is consumed by **member preparation** during deployment; an ordinary
PostgreSQL/Patroni process restart does not run APT. Use the supported rolling
agent deployment after installing the release containing qualified new pins:

```sh
karactl -n NS clusters upgrade-agents NAME --wait --timeout 30m
# To re-run preparation on members already reporting this build:
karactl -n NS clusters upgrade-agents NAME --include-current --wait --timeout 30m
```

The rollout preserves each member's applied PostgreSQL version/options. It
redeploys one member at a time, non-primary members first, switches away from the
primary before its deployment, and waits for native readiness/build acknowledgement
and replica replay before advancing. HA health gates include local etcd health
when the agent advertises that capability. Take an etcd snapshot and a validated
database backup first; verify all etcd endpoints and quorum before starting, and
after **each** member returns. Never restart/redeploy all etcd members together.
For Citus, preserve quorum independently within every replication group.
Singletons have downtime; backend preparation/deployment semantics still apply.

The current `etcd-server` and `etcd-client` pins are both `1:3.5.33-1.noble`.
Upstream [3.5.35](https://github.com/etcd-io/etcd/blob/main/CHANGELOG/CHANGELOG-3.5.md)
is the requested 3.5 security-maintenance target, but as of 2026-11-05 it is absent
from the Percona Noble indexes for PG16/17/18. These pins remain unchanged rather
than introducing an unresolvable deployment. Do not claim the newer dependency
fixes are present until actual packages/binaries are qualified and rolled out.
After a qualified rollout, inspect installed package versions and the running
`etcd --version`, `etcdctl version`, Patroni health/leadership and replica replay.
At completion the existing per-database extension updater runs for installed
selected profile extensions; see [profile SQL maintenance](profiles.md).

pgvector 0.8.7 uses locked per-major source bundles rather than the old Percona
0.8.6 APT payload, for both the `pgvector` profile and Supabase PG17. Preparation
diverts package-owned files to `.distrib` and atomically publishes the verified
bundle without removing package dependents; existing database objects are retained. Follow the
[vector binary/SQL migration and index checks](profiles.md#pgvector-security-maintenance).

## Existing version drift

v0.4.0 profile installation could upgrade the actual PostgreSQL server without
changing the desired release; old agents also reported the assigned release.
Before refreshing an old agent or redeploying an existing runtime, inspect
`SELECT version()` on **every data member** using verified TLS. Status from an
old agent cannot establish that the server matches the specification.

Updated agents report the SQL-observed Percona product release. An unexpected
difference from `spec.version` raises `VersionDrift=True` with the affected
members, releases and operator guidance; the cluster is Degraded rather than
Ready. Assigned/checkpointed source releases during a forward minor or major
upgrade are expected: the cluster remains Updating, without drift incidents.
After a confirmed mismatch, missing version observations retain
`VersionDrift=Unknown` and Degraded readiness until fresh SQL matches the target;
an unknown observation alone does not invent drift on an unaffected member.
No last-known or desired release substitutes for an unavailable member version.
The control plane never rewrites `spec.version` or automatically downgrades an
observed newer server. Runtime preparation below an observed release is blocked,
including an agent-only rollout.

Take a backup and explicitly select the observed catalog release or a supported
newer release through the cluster API. For example, if the specification says
17.10.1 but SQL reports Percona 17.11.1, select 17.11.1, complete the same-major
reconciliation/agent refresh, and verify all members agree. Take a new backup of
that aligned release before requesting a major upgrade. Unresolved assigned/
observed drift blocks major-upgrade preparation with a specific diagnostic,
not a misleading missing-backup error. Never attempt to resolve drift by
installing older binaries over a newer running data directory. See the
[v0.4.1 upgrade notes](../upgrade.md#upgrading-from-v040-to-v041).

## Create

Save `postgres.yaml`, choose a [namespace](../namespaces.md), then create:

```yaml
name: appdb
spec:
  provider: postgres
  version: 17.11.1
  topology:
    type: single
  components:
    engine:
      replicas: 1
    extra:
      proxy:
        replicas: 1
  tls:
    mode: requireTLS
    ca: selfSigned
  engineOptions:
    synchronousMode: "off"
    parameters:
      max_connections: "100"
    proxy:
      readWriteSplit: false
      readerPort: false
```

```sh
karactl -n NS clusters create -f postgres.yaml --wait
karactl -n NS clusters status appdb -o json
karactl -n NS clusters members appdb -o json
```

Quote `"off"` in YAML if your YAML tooling interprets it as a boolean. For HA, set topology `ha` and engine replicas 3 or 5. Names are lowercase alphanumeric, start with a letter and follow the shared API's cluster-name bounds. Wait timeouts do not cancel work; observe the existing operation/generation rather than submitting another create.

Availability sampling overlaps each member's platform runtime/task inventory
with its agent and native PostgreSQL observations. ProxySQL instance checks and
placement use the same task inventory within that sweep. HA member count must
not add serial platform-read budgets after native health has been collected.
Count/resource convergence additionally waits for the exact requested live proxy
count and current configuration, native readiness and an ONLINE writer on every
instance before committing applied bounds; a backend operation receipt alone
does not admit new replicas.
The bounded freshness lease is unchanged: unavailable platform or native reads
still withdraw readiness rather than reusing a previous healthy sample.
PITR status reuses the same sweep's unique fresh writer and recovery watermark;
it does not probe unavailable or not-yet-recreated peers a second time during
resume. Without a fresh unique writer, PITR coverage is reported unknown rather
than extending the health sweep or reusing an old recovery watermark.
Existing members can renew availability independently while ordinary reconciliation
is busy, including during non-Ready lifecycle or maintenance-deferred work without
completing that lifecycle or acknowledging its generation. PostgreSQL's idle Sync
still checks ownership,
runtime recovery and proxy readiness, which can involve several serial platform
reads even with no desired changes. These lifecycle safety checks no longer
need to finish before the next availability sweep. Status-only publication is
fenced against concurrent lifecycle checkpoints; the four-second member probe,
five-second sweep, retry count and fifteen-second lease remain unchanged.

On Dokploy, proxies keep an already admitted PostgreSQL member in discovery
during its owned rolling restart, including the gap between old and replacement tasks.
Native monitoring still decides whether it can serve; the agent's postmaster
epoch check can recover it without waiting for the next configuration pull.
Retired, replaced, stopped and failed lifecycle identities are not retained.

During a PostgreSQL rolling restart behind ProxySQL (agent upgrade,
configuration restart), expect a write gap of a few seconds when the writer
restarts or moves. Set the client connect timeout to several seconds and retry
failed writes.

## Options

`engineOptions` is a strict object: unknown fields and `null` are rejected. `engineConfig` is not accepted.

- `synchronousMode`: `off` (default), `on`, `strict`. Strict HA can block writes when a synchronous standby is unavailable; it is not protection against every client durability override.
- `profiles`: additive workload set such as `[postgis, pgvector]`; absent means none. See [profiles, availability and upgrade rules](profiles.md).
- `parameters`: string-valued allowlisted PostgreSQL settings, including connection/memory, planner, logging, timeout and selected WAL/checkpoint tuning. Engine-owned networking, TLS, archiving, replication and preload settings cannot be overridden. See [`options.go`](../../internal/engine/postgres/options.go) for the exact allowlist.
- `proxy.readWriteSplit`: default false; SELECT-pattern reader routing is opt-in, not a general SQL classifier or read-after-write guarantee.
- `proxy.readerPort`: default false; enables the private reader listener on 5433. The managed public endpoint is 5432.

The catalog also describes `distributed` admission for [Citus](https://www.citusdata.com/) formations (see
[distributed operations guide](distributed.md) and [ADR 0046](../adr/0046-citus-distributed-topology.md)). This topology requires a
locked, resolvable `citus-pg<major>` native artifact for PostgreSQL 16–18; builds
without that artifact reject it. `components.engine.replicas` is the per-group
count, either 1 or 3 (default 3), and three-member groups require a proxy.
`engineOptions.citus` is a strict object with `workerGroups` (1–8, default 2)
and `database` (nonempty, at most 63 bytes, default `app`). Citus options are not
accepted for single/HA clusters. Conversion to or from distributed topology
and distributed major upgrades are rejected.

## Access and ports

Use [native roles, databases, grants and TLS](access-and-tls.md), not [MongoDB](https://www.mongodb.com/)-shaped `db-users`/`db-roles`. Ordinary connection summaries contain no password; credential reveal is separately authorized. Managed login passwords are synchronized into ProxySQL; SQL-created roles are not automatically routable through it.

Managed services use [consumer bindings](bindings.md) for owned databases, sealed credentials, rotation and dependency guards.

| Listener | Port | Scope |
| --- | --- | --- |
| PostgreSQL client endpoint | 5432 | Proxy service; private or opt-in public TCP; direct single member when proxy disabled |
| Optional proxy reader | 5433 | Private |
| PostgreSQL on data members | 5432 | Private replication/internal access, except explicit proxy-free single exposure |
| Patroni REST | 8008 | Private, TLS/authenticated |
| etcd client / peer | 2379 / 2380 | Private, mutual TLS |
| ProxySQL admin | 6132 (PG), 6032 (MySQL) | Loopback only |
| Member control | 9443 | Private management only |

## Limits

- ProxySQL does not implement the entire PostgreSQL protocol; review [driver/protocol limits](access-and-tls.md#proxy-compatibility) before selecting it for an application.
- HA requires quorum and reconnect-capable clients; no failover-time SLA is implied.
- Only single→HA and HA 3↔5 transitions are supported; no HA→single or disk shrink.
- Adjacent major upgrades are offline, backup-gated and use `pg_upgrade --link`; no downgrade or skipped major.
- Restores are destructive/offline and engine driver/major matched. Replication is not a backup.
- Native proxy artifacts target [Linux](https://www.kernel.org/) amd64/[Ubuntu](https://ubuntu.com/) 24.04. See [native artifacts](../native-artifacts.md), [operations](operations.md) and [ADR 0034](../adr/0034-postgres-engine.md).
