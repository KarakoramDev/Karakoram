<!-- SPDX-License-Identifier: Apache-2.0 -->
<!-- Copyright 2026 The Karakoram Authors -->
# Encryption at rest

## Warning: permanent data loss

> **Losing the KMS key or access to the KMS makes all data of this cluster, including every backup, permanently unrecoverable.** Karakoram cannot recover it. Keep independently recoverable KMS backups and escrow material, preserve required key versions and access policies, and test a restore before relying on a recovery chain.

A database backup and a [control-plane state backup](control-plane-backup.md) do not replace the external KMS key. Preserve the installation master key separately from control-plane state as well.

## Protection and threat model

Encryption at rest protects database volumes, platform snapshots, detached or decommissioned disks, copied data directories and backup objects, subject to the engine limitations below. It is opt-in for **new clusters only**, through immutable `spec.encryption`.

It does not protect a compromised running member: the agent and engine hold plaintext keys and pages in memory, including engine caches. There is **no RAM encryption**. It does not protect against compromise of the control plane together with its stored KMS credential in automatic mode, or a malicious KMS operator. Engine logs can contain query literals. TLS and database authorization remain necessary; see [security](security.md).

pgBackRest repository passphrases are supplied through member process
environments. After a PostgreSQL restore, the source repository key stays in
the member's process environment until the next restart. A database superuser
or a role able to read server files can read that environment; this is within
the running-member compromise boundary, not protection against SQL
administrators.

Manual mode relocks when the agent/container loses its in-memory keys, not
when only the database process restarts under a running unlocked agent. The
container already holds the key; relocking a database-only restart would add
operator toil without reducing that exposure. There is no `clusters lock`
command in v0.5.0.

## Modes and availability

| Mode | Credential custody | Member start/restart |
| --- | --- | --- |
| `automatic` | Control plane stores a KMS credential sealed under the installation master key | Karakoram obtains a short-lived KMS delegation and unlocks unattended |
| `manual` | Human supplies a one-time KMS credential; it is never persisted | Member stays **Locked**, with its database stopped, until a human unlocks through CLI, API or UI |

In manual mode, agent/container restarts require human unlock. Database-only
restarts under the same running unlocked agent do not:

| What relocks / what doesn't | Manual-mode result |
| --- | --- |
| Agent or container restart | **Locked**; human unlock required |
| Platform restart or maintenance that restarts the member container | **Locked**; human unlock required |
| Agent upgrade | **Locked**; human unlock required |
| Replacement, scale-out or any new member | **Locked**; human unlock required |
| Container crash | **Locked**; human unlock required |
| Database crash restart under a running unlocked agent | Stays **Unlocked** |
| `clusters restart` of the database process under a running unlocked agent | Stays **Unlocked** |
| Config-change database restart under a running unlocked agent | Stays **Unlocked** |

The key is already in that container's memory during a database-only restart;
relocking would add toil without reducing exposure. There is no `clusters lock`
command in v0.5.0. Enough restarted containers can lose quorum. Arrange operator
coverage before rolling maintenance; unlock each restarted member and wait for
native readiness before continuing. The member agent remains available for
management while the database is Locked. Unlock and KMS-credential operations
are **never available through MCP**, even in readwrite mode.

Automatic mode permits the control plane to share the cluster's hosting platform, but warns with `EncryptionKeyReachableFromPlatform`: that platform can reach the stored credential and therefore the key. Unknown placement is treated as potentially shared. Set `KARAKORAM_CONTROL_PLANE_PLATFORM` to describe the control plane's platform when automatic detection is unavailable; this is a warning, not a platform-isolation guarantee.

## Key hierarchy and custody

1. The key-encryption key (**KEK**) stays in the external KMS: v1 supports HashiCorp Vault or OpenBao Transit through plugin type `vault`.
2. A random 256-bit cluster root key (**CRK**) is stored only KMS-wrapped in control-plane state. Creation first wraps, unwraps and compares it in an **escrow check**; failure refuses creation. API, CLI and UI show the KMS key identity/version and the **KCV**, a key check value derived as `HMAC-SHA256(CRK, "karakoram key check v1")[:8]`. A KCV identifies a matching key; it is not recovery material.
3. Engine-generated keys are encrypted by the member's local key broker under a CRK-derived key. The control plane stores only these engine-key ciphertexts. A short-lived, single-use response-wrapped KMS delegation lets the agent retrieve the CRK directly; routine unlock does not send plaintext CRKs through the control plane.
4. Separate backup keys are derived from the CRK for pgBackRest and XtraBackup; derived backup keys are not persisted.

An encrypted restore imports the source's wrapped keyring and engine-key ciphertexts; the new cluster has its own CRK for subsequent writes. Historical keys are needed for historical backups and logs. Keyring and engine-key ciphertexts remain in control-plane state, including state backups, after cluster deletion while retained recovery material needs them. Do not manually erase them. A member's cached configuration holds locally needed credentials, not database data or plaintext data-encryption keys.

Broker deletes tombstone engine-key versions rather than erasing their material.
Unlike ordinary Vault KV deletion reads, native broker data reads still return
retained versions (including explicitly requested versions) with an empty
`metadata.deletion_time`, so engine clients can use historical keys. This
data-read view does not undo retirement: the metadata endpoint reports the
actual tombstone `deletion_time`, and control-plane deletes retain that durable
retirement record. Restored data directories and archived binlogs can therefore
recover historical master keys after rotation. Broker path listing refreshes
the control-plane catalog with a bounded 250 ms cache and serves cached paths
when the control plane is unreachable.

## Prerequisites

- Use v0.5.0 or newer control plane and member agents.
- Prepare a Vault/OpenBao Transit key, least-privilege policy and token or AppRole credential using the [KMS plugin guide](kms-plugins.md#vault-and-openbao-reference). Manual create/verification needs more permissions than an unlock-only credential; rotation also needs rewrap access.
- The control plane **and every data member** need network reachability to the KMS over HTTPS with a trusted certificate. Members redeem delegations directly; control-plane connectivity alone is insufficient.
- Prepare registered backup storage and test member connectivity.
- Choose a supported engine/version and plan how KMS backups, access renewal and restore testing will survive loss of the hosting platform.

## Create an encrypted cluster

### 1. Register a namespaced KMS provider

Use the API below or `karactl -n NS kms-providers create transit --address https://kms.example.com:8200 --transit-mount transit --key-name karakoram --auth token`. These API paths are relative to `/api/v1`; use normal [authentication and CSRF rules](api.md#authentication). Save the API request as:

```json
{
  "name": "transit",
  "type": "vault",
  "config": {
    "address": "https://kms.example.com:8200",
    "transitMount": "transit",
    "keyName": "karakoram",
    "auth": "token"
  }
}
```

Submit it to `POST /kms-providers?namespace=NS`. For automatic mode, supply the provider's write-only `credential` through a protected input, or the CLI's `--credential-file` option. Never place credentials in public `config`, shell history, command arguments or a checked-in file. Manual mode does not need a stored provider credential. Reads return `credentialConfigured`, never the credential.

### 2. Verify access and key identity

Call `POST /kms-providers/transit/verify?namespace=NS` with `{}` to use the stored credential, or supply a one-time `credential` in the body. Check `verified: true` and inspect `key.name`, `key.version` and `key.minDecryptVersion`, not just the HTTP status. CLI: `karactl -n NS kms-providers verify transit`; use `--credential-file` for a one-time credential. Verification is not the create-time escrow check; creation still has to pass its own wrap/unwrap comparison.

Referenced providers cannot be deleted or redirected to a different key/configuration. Retained keyrings can keep a provider referenced after cluster deletion. See [KMS policy and configuration](kms-plugins.md).

### 3. Choose the engine and set encryption

Start with a complete create request from the engine guide. Add this object under `spec`:

```json
{
  "encryption": {
    "mode": "automatic",
    "kms": "transit",
    "acknowledgeDataLoss": true
  }
}
```

Submit the complete `{name, spec}` to `POST /clusters?namespace=NS`. For manual mode, change `mode` to `manual` and supply `spec.encryption.credential` as a one-time write-only input for the escrow check. It is never saved in the cluster spec. Creation requires explicit acknowledgement of this exact warning:

> Losing the KMS key or access to the KMS makes all data of this cluster, including every backup, permanently unrecoverable.

| Engine guide | Encryption-supported versions | Topologies |
| --- | --- | --- |
| [PostgreSQL](postgres/README.md) (`postgres`) | 17, 18.6.1 | `single`, `ha`, `distributed` (Citus) |
| [Supabase](supabase/README.md) (`supabase`) | PostgreSQL 17 | Supported Supabase database topologies |
| [MySQL](mysql/README.md) (`mysql`) | 8.4 | `single`, `group` |
| [Percona XtraDB Cluster](mysql/README.md) (`pxc`) | 8.4 | `cluster` |

MongoDB encryption is not yet supported; it is planned for a later release.
Client-side encrypted backups must be ready before MongoDB can support `spec.encryption`.

The encryption object is identical for each engine; retain its own provider name, exact catalog version, topology and required components. Inspect `karactl providers list` or `karactl providers get PROVIDER` for each catalog version's encryption support. For CLI file creation, put `mode`, `kms` and `acknowledgeDataLoss: true` under `spec.encryption` in the complete request file:

```sh
karactl -n NS clusters create -f cluster.yaml
```

For manual mode set `spec.encryption.mode: manual` in the file, then submit `karactl -n NS clusters create -f cluster.yaml --kms-credential-file CREDENTIAL_FILE`. Do not put the credential in the file or combine `-f` with encryption convenience flags. The request file and credential cannot both read stdin (`-`). The [CLI reference](cli.md) defines the command flags and input handling. In the [web UI](web-ui.md), select the KMS provider and mode in cluster creation, supply the manual credential if needed, and tick the data-loss acknowledgement before submitting. Inspect the resulting key identity and KCV in the cluster detail page.

Cluster creation accepts asynchronous provisioning. Inspect `status.encryption.keys` for `kmsKey` and `kcv`, `status.encryption.lockedMembers`, individual member states and native readiness. For manual mode, unlock new Locked members; accepted creation alone does not start them.

One-time KMS credentials are excluded from API request idempotency fingerprints.
Retrying an otherwise identical create with the same `Idempotency-Key` and a
refreshed credential is the same request, not a conflicting create. See
[API retry semantics](api.md#safe-retries-with-idempotency-key).

## Unlock manual-mode members

Provide the KMS credential through protected standard input:

```sh
karactl -n NS clusters unlock orders --credential-file -
```

The API equivalent is `POST /clusters/orders/unlock?namespace=NS` with write-only `credential` and optional `ttlSeconds` (60–3600; default 600). It requires **`clusters:unlock`**, available to operators but not viewers by default. The response lists `members` and `expiresAt`: it acknowledges pending delegations, not completed database startup. The credential is discarded after issuing the short-lived member delegations. A control-plane restart loses pending manual delegations; submit a fresh human unlock if needed.

CLI `--ttl` accepts whole seconds or a duration from `60s` to `1h` (60–3600 seconds; default 600).

The UI offers the same human unlock action on the cluster detail page. Check that Locked members become Unlocked and native replication/quorum recover. Unlock does not grant SQL/database permissions. It is never an MCP tool.

## Rotate encryption keys

First rotate the KEK in Vault/OpenBao using a separately authorized KMS administrator; see [KMS rotation](kms-plugins.md#rotation). Then request:

```sh
karactl -n NS clusters encryption rotate orders
```

Or call `POST /clusters/orders/encryption/rotate?namespace=NS` with `{}` in automatic mode, or a write-only `credential` in manual mode. Manual CLI rotation accepts `--credential-file`. Follow the returned Operation to completion and inspect `status.encryption.lastRotation`.

Karakoram rewraps the cluster keyring under the newest KEK version without reading plaintext CRKs, then rotates PostgreSQL principal/server keys or MySQL/PXC InnoDB and binlog engine keys; PXC also runs `ALTER INSTANCE ROTATE GCACHE MASTER KEY`. The CRK itself is not rotated. Keep old KMS versions decryptable while any retained ciphertext requires them; rewrapping current state does not rewrite older control-plane state backups.

Group Replication designates exactly one InnoDB executor, which must still be
the ONLINE primary with the expected server UUID when it executes. Binlog
master keys rotate locally on every member without lifting `super_read_only`.
After InnoDB rotation, the primary captures `GTID_EXECUTED`; every expected
member must execute that barrier within 30 seconds and have no applier worker
errors. Success also requires the complete expected membership ONLINE.
PXC rotates InnoDB, binlog and GCACHE keys on each member with `wsrep_on=OFF`
on a pinned session, then restores the session setting. Success requires every
PXC member Primary/Synced with the expected cluster size.

The keyring rewrap is committed before engine rotation. If a later rotation or
membership check fails, the operation and `lastRotation` report Failed, explicitly
identify the committed KMS key version and include bounded native diagnostics.
This does not roll back the rewrap or remove old engine keys. Before any KMS
rewrap or native rotation, Karakoram atomically persists an attempt-consumed
checkpoint with Running rotation status. Each request has a single attempt.
After a control-plane restart or a completion-persistence failure, re-entry
terminates without repeating side effects: the previous attempt was interrupted
and its outcome may be partial. The diagnostic retains recorded committed KMS
version, rewrap count and completed members, including in manual mode; an
unrecorded result remains unknown. After investigating member health, submit a
new rotation request (with a new one-time credential in manual mode). Earlier
engine-key versions remain available.
PostgreSQL principal-key rotation is serialized with running backups and replica
seeding and waits for them to finish.

## Backups, restore and PITR

Every backup and PITR archive of an encrypted cluster is encrypted; recovery requires the KMS as well as backup objects, control-plane keyring/engine-key records and the installation master key. A backup records its keyring entry so historical recovery uses the correct derived key. Test both base restore and point-in-time replay.

- An encrypted backup must restore into an **encrypted cluster using the same KMS provider**. Encrypted-to-unencrypted recovery and cross-KMS-provider recovery are refused.
- Physical recovery of an unencrypted backup into an encrypted target is refused; physical copying would retain unencrypted data files.
- pgBackRest encrypts PostgreSQL/Supabase repositories and WAL archives; XtraBackup encrypts MySQL/PXC streams and archived binlogs stay encrypted.
- Supabase database encryption does not encrypt external Supabase Storage objects or every application component's state.

PostgreSQL restore and PITR use the backup's recorded source key, independently
of the new cluster's active backup key. Keep the source key available throughout
recovery; new backups use the new cluster's active key.

See [shared backup lifecycle](backups.md), [PostgreSQL](postgres/backups.md) and [MySQL/PXC](mysql/backups.md). Backups left behind without their key material are unrecoverable.

### Delete encrypted PostgreSQL backups

The control plane never reads encrypted pgBackRest metadata. Deleting an
individual backup set of a live cluster runs on an **unlocked member**. If none
is unlocked, deletion fails retryably with
`encrypted backup deletion needs an unlocked member`; unlock a member before retrying.

Retained or retired sets, including sets from a deleted cluster or an old
generation, cannot be deleted individually. The refusal is
`encrypted retained or retired backup sets cannot be deleted individually; delete the whole repository instead`.
Whole-repository deletion remains available; it removes every recovery set in
that repository, so review retention dependencies before requesting it.

## Migrate an existing cluster

Encryption cannot be enabled in place or added by PATCH. Create a new encrypted cluster, logically copy the data, validate it, take an encrypted backup and test restore before cutting over applications or retiring the source.

- PostgreSQL/Supabase: `pg_dump` / `pg_restore`; recreate and review roles, grants and application state separately.
- MySQL/PXC: `mysqldump` / `mysql`. Ordinary tables inherit encrypted defaults, but dumps explicitly requesting `ENCRYPTION='N'` are **not converted**; review and change those declarations before import.

Existing source backups and exports remain unencrypted unless separately protected. Treat export files as plaintext credentials/data and remove them according to your retention policy after validating the migration.

## Version upgrades

v0.5.0 refuses major-version upgrades of encrypted PostgreSQL and Supabase
clusters with:

```text
major-version upgrade of encrypted clusters is not supported in this release; restore a logical copy into a new encrypted cluster
```

Minor-version upgrades remain supported. To change major version, logically copy
into a new encrypted cluster on the desired supported major and validate recovery
before cutover. MySQL/PXC encryption supports 8.4 only.

## Monitoring and troubleshooting

Monitor cluster conditions **`Locked`** and **`KMSReachable`**, individual agent encryption states, and these namespace/cluster-labelled gauges:

- `karakoram_cluster_encryption_locked_members`
- `karakoram_cluster_encryption_kms_reachable`

Alert on Locked members before a restart wave removes quorum. `EncryptionKeyReachableFromPlatform` is a persistent custody warning in automatic mode, not a KMS availability failure.

A missing Transit key is distinct from a network or authorization failure.
In **automatic mode**, members attempting to unlock report `KMSKeyNotFound`,
count as Locked and cannot start their databases. `KMSReachable=False` with reason
`KMSKeyNotFound` names the configured key from the recorded public key identity.
In **manual mode**, agents waiting for a human remain `Locked`; their polling
does not contact the KMS and the control plane has no credential it may use to
probe it, so while members wait `KMSReachable` is `Unknown` with reason
`ManualUnlockPending` rather than claiming reachability, and it does not
diagnose a failed human unlock. The unlock response is the diagnostic for that attempt.
Unlock and restore (a new encrypted cluster from a backup or clone) return HTTP
424 with the existing `kms_error` code and a key-not-found message naming the
configured Transit key and its KMS provider, for example `Configured KMS key not
found: transit/orders (KMS provider vault-prod)`. No credentials or raw
KMS diagnostics are exposed. Already-unlocked members retain their in-memory
keys; deleting a Transit key does not immediately stop a running database.

| State/reason | Action |
| --- | --- |
| `Locked` | In manual mode submit a human unlock; check all data members, including new/replacement members. Do not restart healthy members to fix a Locked sibling. |
| `KMSUnreachable` | Check member and control-plane DNS, HTTPS reachability, CA/name validation, credential expiry and Transit policy. A successful control-plane verify alone does not establish member reachability. |
| `KMSKeyNotFound` | Ask the KMS custodian to recover the original configured Transit key, not create a different key with the same name. Without the original key, existing wrapped roots and backups cannot be recovered. |
| `KeyMismatch` | Check the recorded key identity/KCV and restore provenance with your KMS custodian. Recover the original key/version or correct configuration; never bypass KCV checks or initialize over existing data. |
| Delegation already redeemed or expired | Check KMS connectivity and clocks. Automatic mode obtains a fresh delegation; manual mode needs a fresh human unlock if its pending grant expired or the control plane restarted. Never reuse or log a wrapping token. |
| `PatroniFatalException: Failed to bootstrap cluster` | Inspect the create/restore operation's latest redacted native diagnostic and member logs. A proven pgBackRest `[032]` configuration failure fails the operation; other failures remain visible while retrying and clear after recovery. Raw upstream diagnostics are not returned. |
| `encrypted PostgreSQL bootstrap failed at replica-*` | Inspect the allowlisted stage and fixed category in member bootstrap conditions and the operation wait message. Metadata-session, base-backup, fetched-WAL and missing-native-key-metadata failures remain retryable. Native error text is not published; correct network, certificate/authentication or primary availability problems and wait for streaming recovery. |

## Engine limitations

### PostgreSQL and Supabase

`pg_tde` encrypts user tables, indexes, TOAST and WAL, but **system catalogs remain plaintext**, including object names and `pg_statistic` sampled column values. Executor spill files in **`pgsql_tmp` remain plaintext**. Account for this residue when assessing the threat model.

Only database/data members receive encryption configuration. Proxies and
stateless Supabase components remain independent of the database unlock state;
their own files are not covered by database encryption.

Encrypted PostgreSQL 18.6.1 preparation explicitly installs
`percona-pg-tde18` and `percona-pg-tde18-client` at **1:2.2.2-1.noble**
(extension SQL version **2.2**) alongside server **3:18.6-1.noble**.
Bootstrap, physical replica seeding/promotion, restore and slot/archive recovery
are natively qualified on 17.11.1 and 18.6.1. PostgreSQL 17's server package pulls
its encryption extension as a dependency; PostgreSQL 18's does not.
PostgreSQL 18 encryption is admitted only on **18.6.1** with those exact packages;
other PostgreSQL 18 versions are refused. PostgreSQL 17 admission is unchanged.

First initialization uses a private socket-only postmaster to install `pg_tde` in `postgres`, `template1` and `template0` and create server/default principal keys, then stops it. The first public start already encrypts WAL; bootstrap WAL contains only catalog/key-setup records, not user data. New databases inherit `tde_heap`, and `pg_tde.enforce_encryption` rejects plain heap tables.

Failed encrypted PostgreSQL initialization reports only an allowlisted stage,
fixed category/message, SQLSTATE, PostgreSQL severity and trusted local origin in
member bootstrap conditions and the operation message. Native message text and
raw stderr/log tails are never published. After classification only the sanitized
record remains on disk; successful bootstrap removes all diagnostic output.
A completed active local attempt with structured native `42883`
(`undefined_function`) from PostgreSQL's local function resolver for a required
`pg_tde` API fails the operation. Other failures remain visibly retryable.
Diagnostics require the local pending marker; physical seed/restore invalidates
them and the terminal receipt before copying, even if the physical attempt fails.
Successful initialization clears the condition. A changed bootstrap script, SQL
or PostgreSQL configuration permits a corrected attempt.

The revealed `postgres` superuser can relax `pg_tde.enforce_encryption` or create tables with the plain `heap` access method; such tables stay unencrypted until rewritten with `tde_heap`. Karakoram does not yet report this runtime relaxation; as stated in the threat model, encryption at rest is not protection against SQL administrators.

Only a durable pending marker from an interrupted local `initdb` attempt
authorizes resuming the private socket-only encryption bootstrap SQL against
existing `PGDATA`. A separate durable success receipt confirms completion;
Karakoram never reruns `initdb` over that data directory or starts it publicly
before bootstrap succeeds. Successful physical replica seeding and restores
publish completion provenance without running bootstrap SQL.

Encrypted clusters pin **pgBackRest 2.60.0**. pgBackRest page-checksum validation is disabled (`checksum-page=n`) because it sees encrypted pages; PostgreSQL still verifies checksums after decryption on read. Replica seeding uses **`pg_tde_basebackup --wal-method=fetch`** to copy the primary's original encrypted WAL, rather than decrypting and re-encrypting a streamed copy. Archive/restore wrappers handle decrypted WAL in memory-backed temporary storage before repository encryption or local WAL encryption.

Replica seeding records the primary's encrypted `pg_tde` metadata manifest, then
lets the native fetched backup create and populate the destination metadata
directory from its archive. It verifies the expected files before publishing
completion; precreating that directory conflicts with PostgreSQL 18 extraction.
While restore clients are fenced, a dedicated TLS rule admits the remote metadata
session only for database `postgres` and the replication user, with SCRAM and
a CA-verified member certificate. It uses the same address/CIDR source as
replication, without peer reverse DNS. The seed wrapper presents the member's
certificate and key as Patroni replication does. Outside the restore fence,
metadata sessions use the existing client admission rules.
A temporary physical replication slot retains the required WAL throughout the
backup and is released when the seed session exits, including failed attempts.
Principal-key rotation waits for active backups and seeding; these operations
are serialized. Native WAL-method evidence is required before a seed completion
receipt is published; archive checksum checks remain enabled.

Replica seeding uses the same allowlisted bootstrap publisher and condition
family as local initialization. Its fixed categories identify metadata-session,
base-backup, fetched-WAL-proof and native-key-metadata failures, without publishing
native text or inferring terminal failure. Unstructured native output cannot
provide trusted SQLSTATE/severity fields, so seed diagnostics omit them. Raw seed
output is captured only in a private `/dev/shm` directory, never emitted to the
supervisor, and removed on success or failure. Local deterministic bootstrap
evidence takes precedence over retryable seed diagnostics.

Encrypted PostgreSQL clusters default `max_slot_wal_keep_size` to 20% of the
member's data volume, with a minimum of 1 GiB; an explicit operator parameter
wins. The default is recomputed after an acknowledged disk resize. This
cluster-wide limit also applies to permanent replica slots. A replica that
falls further behind than the cap recovers from the WAL archive without
re-seeding, then resumes streaming. Shipped Patroni 4.1.5 drops and recreates
lost managed physical slots during normal slot reconciliation when they are
eligible for removal (not paused or ignored).
On PostgreSQL 18, an invalidated slot refuses streaming until Patroni's next
eligible slot cycle recreates it; archived replay alone does not restart streaming.

### MySQL and PXC

The per-unlock key-broker bearer is stored with mode `0600` at
`DATA_DIR/karakoram/kms/broker-token` on the data volume for the unlocked
session. MySQL/PXC also stores it in
`SERVER_DIR/lib/plugin/component_keyring_vault.cnf`, in the member's
container-local, per-version server artifacts under `/opt/karakoram`, outside
the data volume. PXC's SST script copies that configuration to
`DATA_DIR/mysql/sst-xb-tmpdir/component_keyring_vault.cnf` on the data volume.
An interrupted SST can leave this copy until the member next reaches Synced.
An orderly lock/clear removes `broker-token`, but not the configuration copies.

The bearer is not a KMS credential. It has no TTL and is accepted only by
that member's loopback broker at `127.0.0.1:8215`; it allows reading, listing,
writing and soft-deleting the member's engine-key records on the `karakoram`
mount. Lock/clear, agent restart or member/container restart ends that session:
the next unlock mints a new bearer and the broker accepts only the new one.
A database-only restart under the same unlocked agent does not end the session.
A volume snapshot or detached volume taken while unlocked therefore contains
a bearer that is useless outside that running member. A process sharing the
running member's runtime/network namespace is out of scope: it already reaches
in-memory keys.

Percona 8.4 data members force `encrypt_tmp_files=ON`,
`innodb_temp_tablespace_encrypt=ON` and
`innodb_encrypt_online_alter_logs=ON`, together with the other encryption
settings; cluster `parameters` cannot override them. The customer `admin`
account keeps its global-variable and table-encryption privileges: it can
relax these settings at runtime (`SET GLOBAL`, until the next database restart)
or create `ENCRYPTION='N'` tables, and anything written meanwhile stays
plaintext on disk; objects created with `ENCRYPTION='N'` stay unencrypted
until rebuilt. Karakoram does not yet report such runtime relaxation. As stated
in the threat model, encryption at rest is not protection against SQL
administrators.

PXC encrypts the Galera write-set cache (`gcache.encryption`) and its on-disk
allocator pages (`allocator.disk_pages_encryption`); Percona labels both a
[tech preview](https://docs.percona.com/percona-xtradb-cluster/8.4/gcache-write-set-cache-encryption.html)
in 8.4. Evaluate them accordingly before relying on PXC encryption in
production.

[Percona's temporary-file encryption](https://docs.percona.com/percona-server/8.4/encrypt-temporary-files.html)
covers filesort spill files, session temporary tablespaces (`#innodb_temp/*.ibt`,
including explicit InnoDB temporary tables and internal on-disk InnoDB tables),
and the global temporary tablespace (`ibtmp1`, including temporary undo).
Native coverage scans open, already-unlinked filesort descriptors while a
result is backpressured, and session/global temporary tablespaces; identical
unencrypted controls must expose the marker for both workloads.

Karakoram does not set `tmpdir` or `innodb_tmpdir`: the server uses its native
[temporary-directory defaults](https://dev.mysql.com/doc/refman/8.4/en/temporary-files.html)
(`tmpdir` is normally `/tmp` inside the container, not the data volume;
unset [`innodb_tmpdir`](https://dev.mysql.com/doc/refman/8.4/en/innodb-parameters.html#sysvar_innodb_tmpdir)
falls back to `tmpdir` for online DDL scratch).
A data-volume-only scan therefore does not inspect every spill file.

Encryption is not a blanket guarantee for arbitrary files in that directory:

- **TempTable memory-mapped overflow is not encrypted** by `encrypt_tmp_files`:
  its [allocator writes directly through a shared mapping](https://github.com/percona/percona-server/blob/8.4/storage/temptable/include/temptable/memutils.h).
  MySQL 8.4 [disables mmap overflow by default](https://dev.mysql.com/doc/refman/8.4/en/internal-temporary-tables.html);
  `temptable_max_mmap` and `temptable_use_mmap` are already excluded from
  Karakoram's parameter allowlist. Do not enable them through privileged SQL.
- **Slow/general/error logs and diagnostics can contain plaintext SQL or
  values**. The [slow log](https://dev.mysql.com/doc/refman/8.4/en/slow-query-log.html)
  and [general log](https://dev.mysql.com/doc/refman/8.4/en/query-log.html)
  record statements, not encrypted engine pages. Slow-query logging remains
  an allowed operator diagnostic: this exposure is documented rather than
  disabling it. `general_log` is not an admitted parameter.
- **External input/export files, CSV/MyISAM tables, and arbitrary SST staging
  or helper output are not covered by the temporary-file switches**;
  table encryption is an [InnoDB feature](https://dev.mysql.com/doc/refman/8.4/en/innodb-data-encryption.html),
  not whole-filesystem encryption.
  `secure_file_priv=NULL` blocks server-side file import/export; client-side
  files and helper logs still need separate filesystem protection.
  Do not treat encrypted XtraBackup payloads as encryption of every staging
  file or metadata file. Only the engine file classes listed above are covered.

XtraBackup stream encryption hides payloads but **not file/table names or all metadata**, including `xtrabackup_checkpoints` and incremental `.meta` files. Binary logs remain encrypted on disk and in archives; Karakoram decrypts them **in memory** for PITR replay/indexing. The supported encrypted binlog format is **v1**; unknown versions fail closed. Old binlog keys remain accessible as soft-deleted historical broker records because archives can still reference them after rotation.

Only MySQL/PXC data members receive encryption configuration and wait for
unlock. ProxySQL does not hold database encryption keys and does not need its
own unlock. The same separation applies to PostgreSQL proxies, stateless
Supabase components and Data MCP companions; relay transport has no database
encryption gate. Citus coordinators and workers are database members and both
receive encryption configuration.

Local `--extra-lsndir` metadata is also plaintext. Binlog archive sidecars expose GTID sets, positions and timestamps, not row data. Restore uses `xbstream -x --decrypt`, with its derived key passed through an inherited pipe rather than written to disk.

### MongoDB

MongoDB encryption is not yet supported; it is planned for a later release.
Client-side encrypted backups are not ready yet, and native WiredTiger encryption alone does not
protect logical backups and PITR objects before they leave the member.

### Unsupported engines and versions

`spec.encryption` is rejected for MongoDB on every version, PostgreSQL 16, MySQL/PXC 8.0 and every other engine: RabbitMQ, Elasticsearch/Elastic Stack, Weaviate, Neo4j, OpenBao, Keycloak and Temporal. Encrypting a supported PostgreSQL source does not make its dependent services' own files encrypted. Engine logs and locally cached credentials retain the exposure described above; encryption is not whole-volume or memory encryption.
