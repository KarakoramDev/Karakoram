<!-- SPDX-License-Identifier: Apache-2.0 -->
<!-- Copyright 2026 The Karakoram Authors -->
# MySQL and Percona XtraDB Cluster

Karakoram offers two native [MySQL](https://www.mysql.com/)-compatible engine drivers. Choose the replication model before creating a cluster; switching engine drivers is not a topology change.

| | Percona Server for MySQL | Percona XtraDB Cluster (PXC) |
| --- | --- | --- |
| Engine driver | `mysql` | `pxc` |
| Server majors | 8.4 LTS default; 8.0 for existing workloads | 8.4 LTS default; 8.0 for existing workloads |
| Topology | `single`: 1 member; `group`: 3 or 5 | `cluster`: 3 or 5 members only |
| Replication | Group Replication, single-primary, `MYSQL` communication stack | Galera certification, encrypted IST/SST |
| Application writer | Group-elected primary | One ProxySQL-routed writer, despite Galera's multi-writer capability |
| ProxySQL | 1–5 replicas; zero permitted only for `single` | 1–5 replicas required |
| Backup types | XtraBackup `full`, `incremental`; optional binary-log PITR | Same lifecycle, separate engine driver provenance and repository |
| Native access | MySQL users, databases and database-level grants | Same MySQL access interface |

Use `karactl providers get mysql -o json` or `karactl providers get pxc -o json` for exact available versions, presets, resources and upgrade paths. Version strings are engine driver-specific; do not substitute a [Percona Server](https://docs.percona.com/percona-server/) version for a [PXC](https://docs.percona.com/percona-xtradb-cluster/) version. Catalog defaults currently select Percona Server **8.4.11-11** and PXC **8.4.11-12.1**. A compatible, checksum-locked [XtraBackup](https://docs.percona.com/percona-xtrabackup/) release is selected with the server; its own compatibility check is not bypassed. Native artifacts target [Linux](https://www.kernel.org/) amd64 with the declared [Ubuntu](https://ubuntu.com/) 24.04 runtime dependencies; see [native artifacts](../native-artifacts.md).

**PXC 8.4.11-11.1 was withdrawn upstream:** Percona replaced it with 8.4.11-12.1,
and the 8.4.11-11.1 tarball pinned by v0.4.0–v0.4.9 now returns 404, so those
releases can't prepare new PXC data members (on Nomad also rescheduled
allocations). From v0.4.10, new and replaced data members install 8.4.11-12.1
and new clusters can no longer select 8.4.11-11.1. After upgrading the control
plane, set `spec.version: 8.4.11-12.1` on every PXC 8.4 cluster; see
[upgrading to v0.4.10](../upgrade.md#withdrawn-pxc-84-artifact) and
[the known issue](../limitations.md#pxc-withdrawn-upstream-download).

Percona Server, PXC and XtraBackup **8.0 reached community end of life on
2026-04-01** ([Percona lifecycle](https://www.percona.com/release-lifecycle-overview/)).
Their catalog entries are deprecated. Fresh empty 8.0 creates and imports into
fresh empty 8.0 clusters are rejected with `spec.version` / `unsupported`; use
8.4 for new workloads. Existing 8.0 clusters continue running, accepting updates,
backups and restores, and retain their offered 8.0 → 8.4 upgrade paths.

Recovery-only creation using `spec.dataSource` remains available for existing
8.0 backups and PITR: physical recovery requires the same engine driver and
major, a validated source, and independent target-local backup storage. Restore
to 8.0 first, verify the recovered data, then upgrade to 8.4; do not restore an
8.0 physical backup directly into 8.4. This exception does not admit empty 8.0
clusters. The existing 8.0 server and XtraBackup 8.0.35-36 artifact locks remain
available for recovery and migration, not renewed community security support.

## Encryption at rest

New MySQL/PXC **8.4** clusters support immutable `spec.encryption`; 8.0 rejects it.
Native keyring encryption covers InnoDB data, redo/undo, binlogs, filesort spills
and InnoDB session/global temporary tablespaces; PXC additionally encrypts Galera
caches (a Percona 8.4 tech preview). The customer `admin` account can relax
encryption settings at runtime until the next restart; see
[encryption](../encryption.md#mysql-and-pxc).
[Percona's temporary-file switches](https://docs.percona.com/percona-server/8.4/encrypt-temporary-files.html)
do not encrypt every file in `tmpdir`. TempTable mmap overflow is disabled by
default and its enabling parameters are unsupported; slow/general logs,
CSV/MyISAM data, external input/export files and arbitrary SST helper/staging
output are not covered. Slow-query logging remains available and can expose
query values. Backup payloads and PITR archives are encrypted, but file/table
names and some backup metadata remain visible.
Karakoram decrypts supported v1 binlogs in memory for replay and rejects unknown
versions. Old keys remain retained for historical archives.

**Losing the KMS key or access permanently loses all data and every backup.**
Read [encryption](../encryption.md) for modes, manual restart/unlock and rotation,
and [backup limits](backups.md#encryption-at-rest). Migration requires `mysqldump`
into a new encrypted cluster; dumps explicitly requesting `ENCRYPTION='N'` are
not automatically converted.

PXC rotates InnoDB, binlog and GCACHE master keys locally on each member with
session replication disabled, avoiding Galera total-order replication of local
binlog re-encryption. GR designates one InnoDB executor, verifies it is still
the ONLINE primary, and rotates local binlog keys on every member without
changing `super_read_only`. Every expected member must execute the primary's
post-rotation GTID barrier within 30 seconds, have no applier worker errors,
and retain complete ONLINE membership. Both topologies verify all expected
members after rotation. A durable attempt latch prevents replay after restart:
an interrupted attempt terminates with a possibly-partial outcome and recorded
KMS/member progress. A new request is required after investigation; old keys
remain available and a failure does not undo committed KMS keyring rewraps.
Before any engine-key rotation RPC, every participant must have a freshly
confirmed runtime identity and ONLINE native status. PXC additionally requires
full Primary/Synced membership and no Galera eviction; GR requires complete
ONLINE membership. A refused preflight sends no rotation RPC. KMS rewraps still
precede this engine preflight and remain committed if it refuses the attempt.

## Create

The UI's **New cluster** wizard lists both engine drivers. Choose a catalog preset, inspect topology and resources, then review TLS, exposure, backups and engine options. **MySQL access** is available on both engine drivers when authorized. A successful create response accepts asynchronous work; wait for the observed generation, member health and application connectivity.

A minimal API-shaped creation file for MySQL:

```yaml
name: appdb
spec:
  provider: mysql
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
```

```sh
karactl -n NS clusters create -f mysql.yaml --wait
karactl -n NS clusters status appdb -o json
karactl -n NS clusters members appdb -o json
```

For Group Replication, change topology to `group` and data replicas to 3 or 5. For PXC, set engine driver `pxc`, topology `cluster` and replicas 3 or 5. Omitting `version` selects that engine driver's default. The engine driver supplies resource defaults; inspect the catalog before production sizing. A singleton is **not highly available**. More members do not guarantee independent failure domains; see [placement limitations](../limitations.md).

## Choose with the failure model in mind

- **MySQL single:** no automatic failover; maintenance interrupts access.
- **MySQL group:** native single-primary election survives loss of the control plane while a majority remains available. Writes can block during quorum loss, then fail after minority fencing. A whole-group outage requires evidence-based re-formation.
- **PXC:** route applications through [ProxySQL](https://proxysql.com/), not independently to every candidate writer. Only a `Primary`, `Synced`, `wsrep_ready=ON` member is eligible. A non-Primary minority rejects reads and writes. Certification does not mean every reader has already applied a commit; flow control can slow the whole cluster. Use InnoDB tables with primary keys and keep strict mode `ENFORCING`.
- **Both:** failover interrupts connections. A timeout can leave the transaction's commit outcome unknown. Reconnect and use application-level idempotency rather than blindly replaying writes. Replication is not a backup, nor a zero-loss or failover-time guarantee.

Physical incremental chains are pinned to a source agent and data incarnation, not a hostname or replication group: replicated InnoDB LSNs are not interchangeable. If that source is replaced, cloned, restored, or unavailable, take a new full backup. Legacy full backups remain restorable, but backups without physical provenance cannot parent or form incremental chains. Backup inventory records the selected member's running version even when a newer desired version is pending, so a fresh old-version backup can satisfy the major-upgrade prerequisite.

The backup API permits that prerequisite while a major upgrade is durably waiting at its backup gate, before rolling side effects, only when the desired version is the sole unpublished configuration change. Combining the version update with scaling, parameters, TLS, or other changes does not bypass normal backup readiness admission.

PXC shared replication-certificate rotation fences backup, restore, and backup-deletion operations until its full-stop recovery journal completes.

## Guides

- [Configuration and topology](configuration.md): supported options, proxy behavior and parameter ownership.
- [Access and TLS](access-and-tls.md): application identities, password rotation and connection examples.
- [Backups and PITR](backups.md): backup chains, GTID coverage, UUID isolation and account recovery.
- [Operations and recovery](operations.md): status, maintenance, scaling, upgrades and safe bootstrap boundaries.
- [Verification](verification.md): environment-selected native suites and recovery acceptance checklist.

Architecture decisions remain in [ADR 0052](../adr/0052-mysql-engine.md) and [ADR 0053](../adr/0053-pxc-engine.md). See [release status and provider availability](../providers.md#engine-availability).
