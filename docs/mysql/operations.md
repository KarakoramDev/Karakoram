<!-- SPDX-License-Identifier: Apache-2.0 -->
<!-- Copyright 2026 The Karakoram Authors -->
# Operations and recovery

[Overview](README.md) · [Configuration](configuration.md) · [Backups](backups.md) · [Verification](verification.md)

## Observe before mutating

Use Overview, Members, Monitoring, Events and Operations together. Acceptance is not convergence: compare desired/observed generation, terminal operation state, member versions, replication eligibility and a real application query. A reachable listener alone is not a healthy writer. While suspended, observations are historical and endpoints are unavailable.

```sh
karactl -n NS clusters status CLUSTER -o json
karactl -n NS clusters members CLUSTER -o json
karactl -n NS operations cluster CLUSTER -o json
karactl -n NS events list --cluster CLUSTER -o json
```

For [MySQL](https://www.mysql.com/) groups, require `ONLINE` membership, one primary, read-only secondaries and the expected member count. The default `BEFORE_ON_PRIMARY_FAILOVER` policy waits for the new primary's backlog before it serves traffic. For [PXC](https://docs.percona.com/percona-xtradb-cluster/), require `Primary`, `Synced` and `wsrep_ready=ON`; `Primary` is [Galera](https://galeracluster.com/) component membership, **not** a promise that every node is the application writer. [ProxySQL](https://proxysql.com/) selects one routed writer. Donor/joining states and SST can temporarily reduce eligibility.

Before Group Replication bootstrap, a SQL-ready server may expose an `OFFLINE`
performance-schema row with an empty member ID. Absence of a row matching that
server's UUID is reported as `OFFLINE` with no member role, not as an unreachable
native status endpoint. This is a nonmember observation, not quorum readiness:
the control plane still requires its durable bootstrap epoch and observed
`ONLINE` primary before admitting the writer. SQL query failures remain errors.
Single-server and PXC readiness use their own existing native checks.

During initial provisioning, members not yet imported into the provider are
reported unavailable without a placement. This includes ProxySQL while it waits
for the first eligible writer. Such members are not a failed infrastructure
lookup; the cluster stays non-Ready until their runtime and native health are
observed. This applies to both MySQL and PXC.

**Known issue since v0.4.0:** a proxy that never joins can leave agent upgrades,
replacement, restart, TLS rotation, backup/restore and active-cluster backup
deletion `Pending` indefinitely behind the member-convergence gate. Data members
keep serving; cluster deletion is exempt, but scale convergence can also stall.
Inspect `karactl clusters members CLUSTER` and repair capacity, image/start,
agent connectivity or missing ONLINE-writer readiness. If a deployment
condition reports reason `DeploymentRetriesExhausted`, correct the cause and
run `karactl clusters retry-deployments CLUSTER`; this grants another deployment
budget, not a readiness bypass. `karactl clusters reconcile CLUSTER` does not
bypass the gate. As a last resort, restore a verified backup into a new cluster
and verify it before migrating clients; do not delete valuable existing data.
See [the known issue](../limitations.md#mysql-proxy-convergence-blocks-operations);
a fix is planned for a later release.

Before a runtime is imported and deployed, observation does not dial its agent
or query Galera: its planned DNS name may not exist yet. PXC keeps these members
in the quorum comparison as unavailable, without advancing the GTID safe
watermark. Galera status probes use the bounded native observation timeout
(currently four seconds), not the entire reconciliation deadline.
PITR/archive status selects only joined data members, so enabling binary-log
archiving during creation does not resolve planned names either.
Initial imports still advance through durable per-member plan, submit and
completion checkpoints over successive reconciliations. A control-plane upgrade
can resume an otherwise healthy create stalled at these checkpoints; do not edit
internal state to bypass observation.

PXC deployment initially starts only the agent. All data runtimes must deploy
before the control plane publishes the seed's bootstrap epoch; only that seed
may start mysqld until it forms a Primary component. Remaining members then start
as SST/IST joiners **one at a time**: a current-formation Synced receipt for the
previous joiner releases the next identity. The same barrier covers scale-up
and restored/recovered follower cohorts, including legacy agents. A runtime
deployment or reachable agent is not native Synced proof or permission to launch
an uninitialized seed as an ordinary joiner.

During create-from-backup, fresh PXC followers have never started mysqld and
therefore have no previous SST identity receipt. The explicit restore action
authorizes SST only after proving their stopped data directory is empty and
has no previous identity, transfer, or bootstrap evidence. This authorization
is durable and resumable; it does not start the follower or bypass serialized
join admission. Existing-data followers still require their own older identity
receipt before the restore action may quarantine and replace their dataset.
The correction is agent-side: replacing only the control plane does not update
already deployed agents.

Galera's local bind address is distinct from its advertised member names.
For agents advertising `capability=mysql-galera-listen-host` on their
authenticated configuration pull, the control plane supplies a numeric IPv4
wildcard on IPv4-only Nomad/Dokploy layouts and an IPv6 wildcard
(`[::]:4567`) on Zerops's IPv6-capable layout. The capability applies even on the
first pull and only to that request. Older agents receive the unchanged legacy
schema without `listenHost`, avoiding their strict decoder's unknown-field
rejection. A fixed agent talking to an older control plane can still receive a
fieldless legacy configuration; its DNS-host fallback is IPv4-only, so full
Zerops IPv6 bind support requires both the fixed control plane and fixed agent.
The pinned Galera provider resolves a hostname listener but subsequently parses
that original host as a numeric outgoing source bind, so using a member DNS name
as `gmcast.listen_addr` can abort connection establishment with `Invalid argument`.
Peer discovery, advertised node/IST/SST identities and encrypted traffic remain
unchanged. The IPv6 wildcard's IPv4 acceptance follows the host kernel's
dual-stack policy; it is not a claim of an IPv4 listener on an IPv6-only host.

An older create may already have started the seed without bootstrap permission
and left uninitialized/foreign-looking data. A control-plane upgrade alone does
not authorize erasing or reinitializing that data. Preserve the logs, volume
contents and identity receipts and follow explicit recovery; disposable empty
test clusters can instead be fully deleted and freshly created after operator
authorization. Never relax the identity guard to make such a create pass.

Proxy provisioning waits for a native-online writer to complete its data-member
join checkpoint, so its first configuration contains an eligible backend.
A pending proxy deployment does not block that initial data join, including
when reconciliation resumes a proxy deployment accepted by an earlier version.

For Group Replication and Galera, managed ProxySQL hostgroups also enforce TLS
in `mysql_hostgroup_attributes.servers_defaults`, with the same weight and backend
connection limit as explicit server rows. Native discovery or revival of a
previously offline member must not fall back to a plaintext monitor connection.
A native `Access denied` monitor error can represent rejection of an account's
`REQUIRE SSL` policy, not only an incorrect password; inspect the native SSL/auth
counters before changing credentials.

This policy is rendered and applied by the **proxy member agent**. Updating only
the control plane or restarting an old ProxySQL process does not install it.
Use the [agent rollout](#agent-rollout) to update existing MySQL/PXC data and
ProxySQL agents. A process restart alone does not replace the agent executable.
Preserve data identities, a verified backup and availability evidence for
valuable clusters.
Do not disable TLS or blindly rotate the shared monitor credential as a workaround.

Monitor connections versus limits, running threads, query/network rates, replication queues/lag, archive lag and proxy provider state. No metric value or local failover experiment establishes a production recovery-time or zero-loss guarantee. Check placements independently: three members co-located in one failure domain do not tolerate losing that domain.

For MySQL/PXC PITR, check **BinlogArchive** as well as the recovery-window end.
`False/ArchiveFailed` and its Warning event mean the writer's last archive pass
failed; the agent log contains the native diagnostic. Fix the reported cause
and retain native binlogs while the next scheduled pass retries the backlog.
The recovery window must advance after uploads, not merely after application
writes. For a parser stall after DDL, install corrected member agents and follow
the [archive upgrade/recovery guidance](backups.md#upgrading-an-archive-stalled-after-ddl).
If unarchived logs were purged, the existing window remains bounded; a new full
backup establishes a new baseline, not a repair of the missing interval.

### PXC GTID history safety

`GTIDHistorySafe=True` means a freshly observed healthy, same-Galera-history
majority has compatible executed histories and no active continuity latch.
Nested prefixes in the active cluster SID are ordinary write lag. PXC may use
the state UUID directly or its bitwise inverse: the inverse is accepted only
when shared by every eligible member and the direct SID is absent. If both
namespaces exist, neither is exempted without an explicit full acknowledgement.
All other namespaces must agree, apart from previously acknowledged member
differences. Equal counts and Galera sequence numbers do not prove equivalence.
Before acquiring certification fences or proxy holds, restore negotiates the
optional agent status capability `mysqlRestoreCertification` on every deployed
data member and proxy. With support on all participants, restore certifies a
replicated managed-schema probe before activating the new backup generation.
Capability negotiation itself owns no controls. Client-fence ownership is
recorded only when the post-installation fencing window begins. Preflight
rejection releases untouched restore ownership; native restore polling failure
retains its frozen checkpoint and original mysqld holds. Failures before
certification starts release any acquired client controls and resume that
original recovery path instead of inventing a certification failure.
ProxySQL processes receive durable restore-owned
stop holds before native re-formation/certification; ordinary direct SQL is
fenced with `offline_mode` from restored startup. The privileged local agent can
still execute the probe. Each member must actually advance the same direct or
inverse namespace as the restored seed, not merely contain an SST-copied SID.
While all restored members are temporarily `deployed` rather than `joined`, the
proxy configuration retains the initialized, admitted restored seed as its sole
candidate if no joined backend exists. This keeps strict agent validation valid
during fence acquisition and release/recovery; it does not start a held proxy or
claim the seed is ready. Native monitoring still decides backend eligibility.
Unowned restores and uninitialized/unadmitted seeds receive no such candidate.
A disagreeing follower is quarantined and re-provisioned by SST from that seed,
with a new formation epoch and at most two attempts per member. Probe histories,
mapping evidence and remedy progress are checkpointed for crash recovery.
Persistent mixed mapping blocks activation and reports
`RestoreGTIDCertified=False/GTIDMappingCertificationBlocked` with operator
guidance. Success, blocked failure and terminal cleanup release the native fence
and explicitly release/start every held proxy; reload alone never clears a hold.
Cleanup attempts all proxy releases even if a data agent is unavailable.
Terminal-cleanup-pending is checkpointed before release. Normal restore recovery,
including initial-restore Sync and control-plane restart, retries every owned
release until cleanup completes; failed certification then settles blocked
without activating. Pre-certification cleanup preserves its original checkpoint.
Existing GTID incidents are never silently cleared. There is no pre-restore
executed-set cache.

Terminal recovery is independent of whether the original queue operation is still
Running: the persisted restore checkpoint owns pending releases. Native-status
failure must not prevent attempts to release every proxy hold. Recovery retries
its checkpointed releases and compares actual member histories.
A direct/inverse mismatch remains a durable GTID incident; repair the
minority from trusted history before acknowledging it with a fresh full.

If any deployed agent lacks the capability, restore follows the legacy path
without new certification fences, proxy holds or probe endpoints. It reports
`RestoreGTIDCertified=Unknown/RestoreCertificationUnavailable`: agents are
outdated/incompatible. Certified restores require corrected agents on **every
data member and every deployed proxy**. A genuinely changed data-member CPU or
memory resource target performs rolling stop/redeploy, but does not replace
proxy agents. Redeploy outdated PXC proxies through a genuinely changed
`spec.components.extra.proxy.resources` target; the whole proxy stops and
redeploys, so plan a client interruption even with multiple replicas. Verify
that all participants advertise certification support before restoring.
**This v0.4.3 existing-cluster certification rollout is not verified live.**
It is distinct from the GR-only monitor-TLS correction. Use a maintenance
window, check capacity and preserve a verified backup and independent recovery
path; expect writer-handoff interruptions or single-member downtime. Do not
roll a cluster that has lost its majority.
Alternatively, restore/clone a verified backup into a new v0.4.3 cluster and
verify member builds, data and client writes before switching clients.
`karactl clusters restart` restarts native processes, not member agents.
On v0.4.7, use [agent rollout](#agent-rollout) only after its native safety gates
are satisfied. See also
[existing-cluster rollout](../upgrade.md#existing-clusters-and-member-artifacts).
The post-restore history comparator remains fully active: real mixed accounting
still records a durable latch and Degraded status, never a silently cleared
incident. The automatic full after an uncertified restore cannot acknowledge
that incident; operator-requested fresh full acknowledgement still requires its
normal complete identity proof.

Automatic re-provisioning requires either explicit in-progress restore ownership
or a durable empty-member admission captured before a new managed volume is
initialized. Birth formation negotiates agent capability and fences client SQL/
proxies before certifying a replicated probe SID mapping. Empty scale/replace
joins fence and unroute only the new members: existing writers and ProxySQL keep
running, and the privileged probe executes on a fenced joiner while the seed
remains authoritative. Certification is required before Ready. A disagreeing
empty member may receive at most two seed-pinned SST
remedies, and only if it has no unique frozen/local GTID history beyond the seed.
Unique data or unproven lifecycle permission fails closed without SST. Legacy
agents acquire no new holds and report `GTIDMappingCertified=Unknown` /
`CertificationUnavailable`; native history comparison remains active.
Admission checkpoints newly observed native Synced members before evaluating its
five-minute stall watchdog; repeated health from an already joined seed does not
extend the deadline. Imported proxies that have never been deployed do not
participate in agent capability checks or client-fence RPCs: their service
identity does not imply a running agent. The persisted fence makes their first
deployment agent-only, with ProxySQL absent from desired processes until release.
In-flight deployments and previously deployed proxies still require fence
acknowledgements; unavailable agents are not skipped. A deliberately fenced
proxy's pending serving deployment does not block data checkpoints or the next
serialized join. All data members must join and pass the replicated mapping probe
before the proxy fence releases; the platform deployment still requires real
serving health afterward (including
Nomad TCP checks). Five minutes without progress fails closed with an explicit
stalled-join diagnostic and retryable member/proxy fence cleanup. Synced receipts
survive cleanup, so releasing admission fences does not stop those members on
configuration reload. Legacy restore follower starts use the same launch barrier.

**Known issue in v0.4.3–v0.4.11 (fixed in v0.5.0):** birth formation could try
to fence an imported but undeployed ProxySQL proxy before reaching its
deployment step. A DNS error such as `no such host` repeated even while the
Galera members were Synced; after about five minutes `GTIDMappingCertified=False`
reported `GTIDMappingCertificationBlocked`. Its message starts “PXC formation
GTID mapping certification blocked” and can include “PXC join admission made
no native Synced/certification progress within five minutes”. The new cluster
stayed Degraded without a proxy/client endpoint. `retry-deployments` only
re-arms exhausted platform deployments, and forced `reconcile` reruns the same
persisted formation block; neither repairs this dependency cycle. With an older
control plane, delete and recreate only the new, empty cluster, never an
existing cluster with valuable data. With a v0.5.0 control plane, a cluster
that already stalled before the upgrade stays stalled, because the formation
block is persisted. From v0.5.1, that block is retried once (event
`GTIDMappingCertificationRetried`) when it recorded no GTID probe, mapping
evidence or state transfer, every data member is joined and a proxy is still
undeployed; certification then runs again with every check, without the
original empty-member admission, and the proxy is deployed once it passes. A
block with GTID evidence, or one recorded again after the retry, stays in
place.
See [the known issue](../limitations.md#pxc-formation-waits-for-undeployed-proxy).

Successful certification retires the empty-member erase permission before client
fence release. Formation certification belongs only to birth, lifecycle-proven
empty joins, or explicit restore. A new history incident or changed epoch on
already admitted members never creates a new certification owner or client hold.
An older certificate is reported as historical/unavailable if its epoch or
incarnations no longer match; serialized native join admission still applies.
Already initialized data never gains automatic erase permission from a history
incident. A rolling restart is not data repair.
The certificate and any original GTID incident are separate: SST, consistent
mapping and equal histories never silently acknowledge a real incident.

There is no separate retry-certification API. A cleanup-complete blocked birth
or restore permits a new trusted-source restore; a disposable blocked birth can
also be deleted/re-created. A blocked empty
scale join can be withdrawn by scaling back to the previously admitted member
count; a pending replacement can be cancelled before retirement. These exits
retire only the unadmitted cohort and release its owned fences, preserving the
existing cluster and any prior GTID latch. A Synced replacement waiting for its
maintenance window is not a stalled join. Neither exit grants data-discard
permission over old admitted members or acknowledges a real incident.

`GTIDHistorySafe=False` / `GTIDHistoryDiscontinuityLatched` records a durable divergence
boundary, the detection time and affected members. The condition appears in the
cluster API and the overview's conditions table. A later restart, equal GTID
sets, SST or forced re-formation does not silently erase that observation.
The `GTIDHistorySafe` condition uses these reasons:

| Status | Reason | Meaning |
| --- | --- | --- |
| True | `QuorumHistoryCompatible` | A compatible configured-member majority is observable, with no active latch. |
| Unknown | `QuorumComparisonUnavailable` | Current continuity certification is unavailable: majority shortage, interrupted observation, or parent deadline/cancellation during journal work. The message distinguishes `comparison`, `observation-budget` and `observation-lock`, with per-member `eligible`, `rpc-error`, `timeout`, `not-eligible(...)` or `no-observation` outcomes. |
| Unknown | `GTIDHistoryPersistenceUnavailable` | History journal loading, state/journal persistence, audit recording or journal-lock acquisition failed independently of parent cancellation; this is not evidence of incompatible histories. |
| False | `GTIDHistoryDiverged` | The comparison proves incompatible history. |
| False | `GTIDHistoryDiscontinuityLatched` | A recorded divergence remains active, including after later equal observations. |

PXC Status starts continuity checking concurrently with required readiness reads;
neither needs the other's RPC results. Both run inside the existing five-second
status-sweep deadline. Readiness uses an immutable cluster snapshot while the
quorum checker owns history-state writes. A completed same-pass sample remains
available to subsequent Sync checks rather than requiring another RPC sweep.
Quorum sampling has its own four-second absolute reservation per observation
pass, matching the existing agent read timeout. Its observation lock is acquired
first with a separate one-second wait; journal-lock waiting is also bounded to
one second. Invalidation and retries do not renew the sampling budget.

Synchronous backup admission (`CreateBackup`/`ValidateBackup`) and PITR-window
requests also reach this check. Outside the status wrapper, a comparison can
spend up to six seconds on these lock waits plus quorum RPCs, in addition to
journal/audit I/O and the endpoint's other work. Parent deadlines may shorten
every stage, and persistence I/O retains that deadline; six seconds is not an
end-to-end HTTP latency guarantee. Repeated callers share the sampling deadline
but may each wait for locks. Parent cancellation/deadline during journal work
is reported as observation-budget exhaustion, not a storage outage.
New divergence is authoritative only after the history journal loads and any
acknowledged frozen-history allowance is evaluated. Cancellation before that
point reports observation-incomplete, not a new divergence; an already-active
incident still takes precedence.

Configured members, including planned or unreachable members, remain in the
majority denominator: five members require three compatible reports.
`no-observation` includes missing agent/service identity, undeployed stages and
the pass's optional-action retry cap. Agent SQL, transport and durable identity
refresh failures appear as `rpc-error`; raw agent error bodies and GTIDs are not
published in the discriminator. Persistent faults can keep Unknown indefinitely;
there is no automatic time-based promotion to safe.

The safe watermark advances only when every configured member is successfully
observed eligible in the same component. An available majority with an unseen
member does not certify that unseen member's intervening history.
An active-SID prefix difference at identical `wsrep_last_committed` positions
on all Synced members is held as a possible in-flight observation race. It
latches as divergence only when the **same stationary discrepancy** persists in
at least two independent complete samples across five seconds, even after a full
acknowledged earlier frozen differences. Any member's wsrep position or executed
GTID change restarts that observation window: repeated torn samples under a
moving writer are not one persistent gap. The safe watermark does not advance
while that suspicion is unresolved; incremental admission and new PITR coverage
fail closed as comparison Unknown. A completed, journal-backed compatible-prefix
comparison does not itself block an agent rollout; an earlier persisted
suspicion cannot exempt a current observation or persistence failure. A cache
hit is not another independent sample.

The guard does **not** stop database service or prohibit full backups. It blocks
operations that would claim GTID continuity across the unsafe interval:
incremental backup chains and PITR/binlog replay spanning it. An independently
valid backup and archived target before the recorded safe boundary remain
restorable. Do not equate the detection timestamp with the first unsafe
transaction: an IST can replay an older transaction under a different GTID.
Comparison unavailability also permits a full backup, but an unavailable durable
journal/state/audit fails backup admission closed because continuity state cannot
be reliably loaded or recorded. Incrementals still require a compatible majority
and no active incident.
For PXC-4493 mixed accounting after activation, re-provision the affected member
from trusted history using managed replacement/SST, then take the fresh full.
A mysqld restart is **not** a repair: it may change the mapping for future
transactions while retaining incompatible old namespaces and restarting numbering
inside the direct SID. Do not mistake that permanent prefix offset for write lag.
The history latch leaves managed replacement, explicit full acknowledgement,
trusted-source restore and deletion available. Replacement fences only its new
joiner; restore and deletion retain their own explicit lifecycle disruptions.
Acknowledgement checks current direct/inverse SID accounting without fencing
clients; an old consistent birth certificate is not proof that a later mixed
mapping was repaired. Incompatible namespace presence, non-prefix differences,
or differences in both current namespaces refuse acknowledgement. One shared
namespace may have ordinary nested-prefix write lag only when its complement is
identical frozen history across all members. Existing mixed probe evidence must
also be repaired. While an incident is active, the saved mapping certificate is
reported as unproven rather than certifying current assignment. Full backup
artifacts remain available if acknowledgement is refused; the latch stays set.

Control-plane upgrade also retires an obsolete post-admission whole-cluster
certification owner when it had no new empty-member admission. Its owned native
fences and every proxy hold are released retryably before restoring the previous
historical certificate. Probe evidence and the real GTID incident are retained;
the cluster stays Degraded-latched until explicit acknowledgement, without
requiring a member-agent upgrade or erasing any member's data.

Preserve logs, executed GTID sets and application evidence. Identify the trusted
quorum and use managed member replacement to provision fresh data from it;
verify both application contents and GTID history. Take a **new full backup**
after detection to establish a fresh PITR baseline. That explicit, successful
full backup is the operator acknowledgement: no flag, restart or status edit
clears the latch. Successful completion requires a complete healthy same-component
member sample and records its directed frozen-SID differences in the sealed
journal. The same acknowledged differences do not immediately re-latch; new,
growing or reversed differences do. This acknowledges history, not data repair
or asynchronous-replica safety. Old chains retain their unsafe boundary. A failed,
cancelled or already-running old full backup cannot clear it. Missing members
cannot authorize an acknowledgement. Each complete successful comparison durably
narrows the usable allowance: healed or removed differences are retired and
regrowth latches again, even after restart or SST. Original acknowledgement
evidence remains immutable. Allowances are bound to formation epoch/group,
managed service/volume/server identities and the server UUID read with executed
history; replacement or re-formation invalidates them. Agents must report that
native UUID to establish an acknowledgement. The journal transition is durable
before `GTIDHistoryBaselineEstablished` is emitted; recorder failures retry.
Recorder outages never prevent committing a newly observed divergence or retiring
healed allowances. Pending baseline events remain retryable even after a newer
incident is recorded; equal histories cannot erase that newer latch.

#### Recovery while a desired-state update is waiting for health

A history latch can keep an otherwise applied resource or proxy-count update
Running: `observedGeneration` remains behind the desired generation until the
cluster is healthy. Cancelling a Running update does not roll back accepted
desired state and is not the recovery procedure.

On versions with incident-full admission, take the same explicit post-detection
full even while that update is waiting:

```sh
karactl -n NS backups create CLUSTER recovery-baseline --type full --storage ARCHIVE
```

The exception applies only to a Degraded PXC cluster with a recorded active
history incident and a formed, settled native lifecycle. Active rollout,
replacement, restore, re-formation, proxy drain and other native operation
ownership must settle first. Reconciliation records that the current desired
generation has natively converged independently of the history-health latch;
the exception requires that receipt, not merely the absence of a rollout
checkpoint. After a control-plane upgrade, allow reconciliation to establish
the receipt before retrying the full. An accepted but unapplied resource/count
change must finish first. A full already queued before a newer spec edit gets
the next exclusive operation turn before that edit starts native work.
The exception does not admit an incremental, cancel the update, mark its generation
observed or clear the latch at admission. The ordinary exclusive backup claim
and complete fresh post-success acknowledgement checks still apply. Repair
genuine incompatible history from a trusted source as described above before
acknowledging; an admitted or successful snapshot is not proof of repair.
After acknowledgement, normal reconciliation can complete the waiting update.
Automatic writer re-anchoring still defers during active updates and is not an
incident recovery mechanism.

On v0.4.3, manual full admission rejects pending generations even in this
state. Upgrade the control plane to a version with incident-full admission,
then use the command above without editing status or the incident journal.
If an upgrade is not immediately possible, an enabled **full** backup schedule
can supply the post-detection full: the scheduler does not require an observed
generation. Deliberately enable or add a full schedule using the existing
backup storage, preserving other schedules, wait for a new occurrence after
detection, and inspect both the backup result and `GTIDHistorySafe`. The same
fresh, complete-member acknowledgement checks apply; repair must precede this
step for genuinely incompatible history. Use this step only after the desired
native rollout has settled. On v0.4.3, avoid new resource/count changes until the
full has finished: a pending backup can block rollout initialization, whose
failed Sync then prevents backup claiming. If already caught in that additional
queue cycle, upgrade the control plane. Restore the intended schedule policy
after recovery. A failed update, restart, equal later GTIDs or an old full is
not a substitute, and merely waiting for the update timeout does not advance
the observed generation.


Both transitions are audited as cluster events: `GTIDHistoryDiverged`
(Warning; boundary, detection time and affected members) when the latch is
recorded, and `GTIDHistoryBaselineEstablished` (linked to the backup operation)
when a fresh full clears it. The upstream cause is tracked as
[PXC-4493](https://perconadev.atlassian.net/browse/PXC-4493).

Do not reset, normalize or inject GTIDs, force bootstrap as a GTID repair, or
attach an asynchronous replica across the affected history merely because rows
or later sets match. An inverse SID alone is not an error: compare the complete
history with quorum. See [backup continuity boundaries](backups.md#pxc-gtid-continuity).

## Agent rollout

```sh
karactl -n NS clusters upgrade-agents CLUSTER --wait
```

MySQL `single`, Group Replication and PXC support the same-version
`upgrade-agents` operation. It freezes the control-plane agent build and member
order, preserves each member's applied database version, runtime, volume and
resources, and journals completed and in-flight members across control-plane
restarts. Current agents are skipped unless `--include-current` is supplied.
If the control-plane executable changes again, finish recovery of an already
submitted member, then submit a new rollout for the new build; the original
operation never silently retargets.

Admission and every new disruption wait for outstanding runtime recovery,
confirmed volume loss, identity conflicts and queued/running member replacement.
A stale `ONLINE` report never makes a lost member a healthy rollout peer.
Operations are serialized per cluster: automatic replacement queueing cannot
preempt an active rollout. If recovery appears mid-rollout, settle the current
member and its routing withdrawal without submitting another executable, then
fail the incomplete rollout with a recovery diagnostic so replacement can claim
ownership without retrying the rollout. Re-run `upgrade-agents` after recovery.
A known deployment receipt still requires its exact target build; confirmed
storage loss instead releases the drain without native readmission and retains
the independent loss routing fence. Cancellation follows the same cleanup path.
Replacement admission refuses outstanding rollout drains, including the
readmission acknowledgement phase.

The proxy phase comes first: deploy the ProxySQL **service**, then require
every live instance to acknowledge the published configuration/credentials,
report a healthy writer and report the exact frozen agent build. Infrastructure
completion alone is insufficient. On Dokploy, a running, deployed, volume-less,
serving-probe-marked incumbent and marked incoming build use serial start-first
replacement with native serving admission and spare capacity. The chosen policy
is checkpointed before submission and retained on receipt-missing replay,
including `--include-current`. A legacy/unmarked first upgrade and cold/stopped
deployment use ordinary deployment; a successful marked upgrade enables later
serving-preserving rollouts. Zerops ordinary whole-service deployment and Nomad's
TCP-gated canary followed by potentially destructive replacement have no
new-build serving guarantee and may interrupt the entire endpoint even with
replicas. Count/resource serving contracts are not executable-rollout contracts.
Plan a maintenance window and client reconnection on every backend.

An already current proxy is not redeployed, but still must pass the same
all-instance configuration/credentials and healthy-writer checks before data
maintenance starts.

Data secondaries/non-writers follow, with the initially observed writer last.
Before each Group Replication data restart, all configured members must be
`ONLINE`, the group must have a primary, and removing that member must retain a
configured majority. Before disrupting a primary, the existing handoff selects
a secondary containing its observed GTIDs, waits for reader admission on every
serving proxy, elects it, and waits for that new primary in writer HG10.
`RECOVERING` is not completion: the member must return `ONLINE` with the exact
target build and be readmitted by every serving proxy.

A planned Group Replication primary handoff is not free of client errors. The
native election and ProxySQL's hostgroup monitoring converge separately. For a
short window after the former primary turns `super_read_only` and before each
proxy routes writes to the new primary, a write sent through that proxy fails
with MySQL error 1290 (SQLSTATE `HY000`, "running with the
--super-read-only option"). The window usually lasts less than a second and is
bounded by ProxySQL's writer health check on each proxy (1-second interval,
800 ms timeout). A statement or transaction rejected with 1290 was not
committed: roll the transaction back and retry it. The rollout deploys the
former primary only after every serving proxy has admitted the new primary as
writer; that barrier does not mean no request failed during the election.

Replacing a proxy task closes the client sessions attached to it, which clients
see as error 2013 ("Lost connection to MySQL server during query") or a closed
connection. Reconnect and retry reads. If the connection drops during `COMMIT`,
the outcome is unknown: check whether the write landed before replaying it.
Use bounded, idempotent application retry for both errors.

Member loss can make Group Replication commits slow. When a member's node or
container goes down, survivors keep trying to reach it while its name no longer
resolves. On Dokploy, after a node loss individual commits took 2–3 seconds
roughly every 12 seconds for about six minutes, starting with a stall of about
8 seconds; a container failure on a running node caused one stall of about
9 seconds until Swarm restarted the container. On Nomad a node loss caused no
stalls in testing because the member's name stays registered while the node is
down. Writes continue between
stalls and no acknowledged write is lost. On Dokploy and Nomad,
`replace-member` for a member whose node is down stays `Pending` until the node
returns. From v0.4.11, replacing a member whose volume was confirmed lost keeps
its retired name failing fast on every survivor once all surviving members run
the v0.4.11 agent, so the replacement no longer adds a stall window; with older
agents the cluster shows the `RetirementUnprotected` warning and commits can
still stall for about five minutes after the lost member is retired. Replacing a
healthy member does not have this window. See
[the known issue](../limitations.md#mysql-gr-stalls-after-member-failure).
A client whose read timeout expires
during `COMMIT` sees error 2013 ("Lost connection to MySQL server during query"),
usually without a SQLSTATE, and does not learn the outcome. In testing, every
commit that timed out this way had been applied. Treat a timed-out commit as
possibly applied: check whether the write landed before retrying it, or use
unique request keys so a retry cannot apply it twice. A longer client read
timeout (for example 10 seconds) can turn these errors into slower commits.
Keep automatic lost-volume replacement disabled.

PXC requires safe GTID-history observations with no latched divergence, and a
full-size Primary component whose members are all Synced, ready and connected.
Before restarting its routed writer, the rollout selects a caught-up,
proxy-eligible survivor, withdraws the old writer from proxy configuration and
waits for the selected survivor in HG10 on every proxy. The temporary routing
withdrawal does not retire the data identity or alter Galera peers. The existing
same-member/same-volume restart keeps its joined admission and certification
fences; it rejoins through normal Galera IST when available (SST otherwise),
never by acquiring fresh empty-member replacement authority. Completion requires
Synced in the full Primary component, exact build and proxy readmission.

Each new member disruption waits for the maintenance window, including retries
after a deferred submission. Closing the window does not abandon a member after
actual writer handoff or a receipted deployment: native recovery and exact build
acknowledgement finish before stopping between members. Merely selecting a
handoff target does not bypass the window. A crash or transport failure can leave an
unreceipted deployment intent with an uncertain outcome. Cancellation never
submits that deployment again: it waits for native health and proxy routing to
settle at the old or target build, then stops. Normal replay rechecks the window
and native safety before resubmission. The operation also reuses retained-member
native rejoin for peers while ordinary synchronization is paused.

The checkpoint records the member's pre-upgrade instance builds. On normal
replay after a lost deployment reply, native readiness and the exact frozen
target on every expected instance prove completion when that target differs
from the recorded pre-upgrade build, regardless of `--include-current`.
For an explicit refresh whose instances already reported that same target,
build identity cannot prove whether the deployment was accepted: the backend
contract has no deployment lookup. That ambiguous case conservatively redeploys
through the maintenance and native-safety gates and can repeat an accepted
same-build refresh. Cancellation still never submits another deployment.

If an operation becomes terminal without running its cleanup, ordinary
synchronization settles any orphaned PXC writer-routing withdrawal using native
readiness and a healthy routed writer, readmits the member, then releases its
owner marker. This recovery accepts the old or target build, never starts an
agent deployment, and must complete before another operation is admitted.

Cancellation is not rollback. Single topology has no writer handoff and incurs
**database downtime** while its sole runtime is redeployed.

Rolling maintenance, replacement, scale, restore, recovery, pending structural
work and TLS rotation must finish before starting the rollout. Operation steps
and messages identify the member, writer handoff, native readiness and build
wait; `AgentsCurrent` remains the shared build inventory. Unknown/stale native
or proxy evidence is never permission to advance.

## Restart, configuration and scale

- Dynamic allowlisted parameters can apply live. Startup-only parameters and resource changes use managed rolling maintenance. Keep configuration in the specification, not `SET PERSIST`.
- MySQL `single` restarts cause downtime. Groups maintain secondaries first, then move the primary and finish its maintenance. Require a majority throughout; applications reconnect after writer movement.
- ProxySQL replica-count-only changes avoid service-wide restart only when the backend guarantees serving-preserving scaling. Every live replica must acknowledge the desired proxy configuration and report a healthy writer before the new count is committed; at least one serving replica must remain. Scale-up can proceed outside the maintenance window; scale-in waits for the window, including after control-plane restart.
- ProxySQL resource-only changes similarly avoid service-wide stop/redeploy only when the backend guarantees a serving-preserving resource update and approves that particular transition. The version, replica count and acknowledged startup/runtime configuration must be unchanged. The control plane checkpoints intent before updating the running service, adopts the backend operation on replay, and commits resources only after operation completion and configuration/writer readiness on every expected live instance. Resource updates **still require a maintenance window**, including a recheck immediately before submission: unlike count-only scale-up, they can replace serving instances.
- Unsupported resource transitions, combined resource/count changes, version or startup/runtime changes (such as enabling the reader port), and older deployments without an acknowledged runtime hash retain service-wide stop/redeploy. These changes can briefly interrupt the entire application endpoint; schedule a maintenance window. Serving-preserving backend rollouts are not a promise that existing client sessions survive replacement; applications must reconnect.
- The serving-probe runtime marker is excluded from the acknowledged runtime hash: upgrading the control plane does **not** restart an otherwise unchanged legacy proxy or invalidate an existing Nomad count-only fast path. Backends that require the probe, such as Dokploy, independently refuse no-stop updates until a successfully deployed runtime carries the marker; their next requested count/resource change uses stop/redeploy once. Update member executables as required by the backend's proxy-health contract; the marker alone is not evidence of health.
- A terminal ProxySQL resource-update failure remains blocked with an actionable maintenance wait; it never commits the requested resources, blindly resubmits the terminal receipt, or enters replica-count recovery. Restore backend health and supersede the failed resource target to request a new operation. That explicit recovery uses window-gated stop/redeploy, even when reverting to the last committed resources: a partial failed rollout is not proof of backend rollback. A completed backend update with stale, missing or writer-unready proxy instances remains pending until every expected live instance is ready.
- A terminal Nomad ProxySQL scale failure is reported as `MySQLProxyScale=False / ScaleFailed`. The control plane observes surviving replicas instead of waiting forever for the failed target or blindly retrying placement. A backend-proven, placement-free recovery may resume scaling; a different desired replica count can supersede the failure. Reverting to the surviving count still requires healthy backend state and per-instance configuration acknowledgements.
- Managed rolling changes and restarts wait for each rejoined member to be admitted `ONLINE` by **every serving ProxySQL instance**, not merely native `ONLINE`/Synced. Group Replication also waits for the selected secondary in reader HG20 before election and for that same new primary in writer HG10 before taking the old writer offline. Replacement and scale-down use the same retirement barriers. PXC checks a surviving writer candidate in its managed HG10/HG11/HG20 before taking a member offline; its Galera monitor continues to select the routed writer. HG30 and `SHUNNED` never satisfy these waits. `MySQLProxyAdmission=False / WaitingForProxyAdmission` identifies a blocked target; maintenance retries without a timeout that permits an unsafe handoff. These barriers are control-plane-side and work with existing agents.
- Handoff candidates must satisfy both native GTID containment and admission on every serving proxy before selection. If a later native election replaces a checkpointed writer, maintenance checkpoints the newly observed native writer and waits for that identity in HG10 everywhere; stale HG10 placement for the former writer cannot release the barrier.
- PXC replacement joiners remain deliberately unrouted while final-membership certification owns their routing fence. They may enter retirement of their predecessor before that fence is released; retirement still requires an already admitted surviving writer candidate. Proxy admission must not bypass certification or prevent diagnostic replacement, trusted-source restore, or deletion.
- Updated MySQL/PXC proxy agents set the monitor DNS-cache TTL to 5 seconds and refresh to 1 second in both startup and runtime configuration, including single-server proxies. A proxy configuration reload converges this policy after the new agent is deployed; a control-plane upgrade alone does not change the old agent's DNS policy. Proxy admission remains required even with the shorter cache.
- Group primary handoff sends a validated UUID literal to MySQL: parameterized execution is rejected by the native UDF initializer even when a valid UUID is bound. Failed handoffs return bounded, sanitized native diagnostics in operation errors/events; a rejected handoff does not authorize restarting the current primary. This behavior is implemented in the agent, so replacing only the control plane does not update existing agents.
- PXC maintenance preserves a Primary component, waits for healthy Synced members and avoids intentionally removing a majority. Rejoining members use IST when available, SST otherwise. Do not continue a rolling change while state transfer or quorum health is unresolved. A member whose previous launch never reached Synced (an interrupted IST/SST) waits 130 seconds before relaunching so the previous donor's retries expire; see [hostile cluster traffic](access-and-tls.md#hostile-cluster-traffic). A member evicted by Galera for an inconsistency is not rejoined automatically; replace it.
  **Known issue in v0.4.0–v0.4.11, and with older member agents:** an
  inconsistency-evicted member can instead trigger repeated
  `galera state reset outside an unfinished join` start refusals, preventing
  the documented replacement from being claimed.
  Operators can see `Degraded`, affected members `OFFLINE`,
  `GTIDHistorySafe=Unknown` (`QuorumComparisonUnavailable`), repeated Warning
  `ReconcileError` events and a `Pending` operation retaining only its initial
  “Queued replace-member” message, without a wait reason. Restart, scale and
  backup work cannot make progress through the failed reconciliation;
  `recover-quorum` refuses while any Primary component exists. Cluster deletion
  still works, but do not delete serving data: take a logical dump through the
  proxy (for example `mysqldump --single-transaction`), restore it into a new
  cluster and verify recovered data before deleting the old cluster. Do not
  force bootstrap or edit Galera identity/state to bypass the refusal.
  See [the known issue](../limitations.md#pxc-inconsistent-member-blocks-operations).
  v0.5.0 fixes this for a single evicted member. With v0.5.0 member agents, a
  proven post-Synced identity reset is reported as
  `EVICTED`, with `GaleraInconsistent` conditions naming each affected member and
  the `replace-member` remedy. Reconciliation does not retry starting that member
  or treat it as healthy; other reconciliation and queued operations can proceed.
  A single evicted member can be replaced only after every other data member is
  freshly proven Synced in the Primary component; SST uses a proven survivor,
  never the evicted historical seed. If another member is also evicted,
  replacement is refused before allocating a joiner: the final-membership GTID
  certificate cannot complete with that member absent. Preserve the surviving
  Primary, dump its data, and restore into a new cluster instead.
  The identity guard remains fail-closed: do not reset `grastate.dat`, create
  unfinished-join markers, or force bootstrap. Older agents without the typed
  eviction observation retain their existing start refusal; update the agents
  as well as the control plane to obtain this diagnostic recovery path.
- MySQL allows `single`→`group`, adopting the existing data as the seed; `group`→`single` is rejected. Groups scale 3↔5. PXC remains `cluster`, 3↔5 only. Cross-engine driver conversion is unsupported.
- Replacement introduces a new member identity before retiring the old one. Use the managed replace action; do not copy data identity or a stale bootstrap flag into another member. Disk shrink is not supported.
- Suspension with retained volumes preserves the dataset and identities. Resume after all members stop uses the full-outage recovery rules below; it is not an unconditional restart into a writable cluster.
- Resume and runtime recovery restore the previously admitted public TCP policy even while the maintenance window is closed. A pending exposure or allowlist/IP-family change remains deferred and its generation is not acknowledged until the window opens or the generation receives a maintenance override. Admission survives control-plane restarts separately from runtime route receipts. Legacy state migrates acknowledged policy or a matching retained exposure hash; if neither identifies the old policy, recovery stays private until admission.

### Interrupted PXC full state transfer

**Known issue since v0.4.0:** killing or stopping a PXC member during full state
transfer (SST) can leave `sst-xb-tmpdir` in its data directory. Later SST attempts
fail with `FATAL: Found existing …/sst-xb-tmpdir` and “Please remove it or specify
alternative temporary directory location by setting [sst]/tmpdir”. The agent
can report `MySQL did not accept authenticated local connections before deadline`.
The restart holdoff described above does not remove this stale directory.
Other members keep serving.

Recommended recovery is `karactl clusters replace-member CLUSTER MEMBER`,
which allocates a new member and volume rather than reusing the old SST
directory. Fresh-volume recovery was verified natively; this is not a claim
that managed replacement was tested end to end for this failure. If the member
was also evicted as inconsistent and replacement remains Pending, use the
[inconsistent-member guidance](../limitations.md#pxc-inconsistent-member-blocks-operations)
instead. See [the interrupted-SST known issue](../limitations.md#pxc-interrupted-sst-temporary-directory);
a fix is planned for a later release.

### GR retirement and legacy recovery

Full-capability Group Replication retirement waits for **identity-set convergence**,
not an ONLINE-member count. Every non-retiring data member (including the replacement)
must report its own persisted UUID ONLINE in the configured group, and the same
complete native membership: exactly the surviving UUIDs, all ONLINE, at least
one PRIMARY, and no predecessor UUID in **any** state. When all observers expose
native view identifiers, those must agree too. UUIDs are recorded when members
join/are observed; an unknown persisted predecessor UUID blocks retirement.
Healthy retirement checks this after native leave and before backend stop.
Confirmed-loss retirement still fences/stops the old runtime first, then checks
before service/volume deletion, credential cleanup and completion.

An operation waiting on this proof reports `waiting for GR retirement identity
convergence`. A predecessor still listed UNREACHABLE or a RECOVERING survivor
keeps it pending; native GR must expel the predecessor and converge. There is no
timeout that overrides the proof. New healthy replacement and scale-in are
refused before disruption when surviving agents lack full `GroupView` capability;
complete `karactl -n NS clusters upgrade-agents CLUSTER --wait` **before**
starting them or healthy placement repair. If an unapplied scale-in desired
count blocks rollout, restore that unapplied count, upgrade, then reapply scale-in.
Unknown/unreachable capability also refuses admission. Exact refusal messages and
the ordered procedure are in [the v0.4.9 guide](../upgrade.md#gr-capability-and-legacy-recovery).

Two exceptions use the weaker released ONLINE/count proof, **not** full UUID-set
convergence:

- In-flight structural work started before the control-plane upgrade completes
  with Warning `LegacyGRRetirement`:
  “Completing legacy in-flight GR structural work using the pre-upgrade ONLINE/count proof, not the full UUID identity barrier; upgrade surviving agents before starting new structural work”.
- Confirmed-loss replacement, explicit or automatic, is admitted with positively
  known legacy survivors after the existing majority, same-group, GTID and donor
  checks. At admission, Warning `LegacyGRRetirement` states:
  “Admitting confirmed-loss GR replacement using the released ONLINE/count proof because surviving agents lack full GroupView capability; upgrade agents after recovery with karactl -n NS clusters upgrade-agents CLUSTER --wait”.

Observe existing native recovery and cleanup to completion, then upgrade agents
before healthy structural work. Unknown/unreachable observations do not select
legacy mode; full-capability work remains strict even if capability is later lost.
The legacy proof does not establish exact UUID convergence and retains its weaker
released membership guarantees.

Cancelling a confirmed-loss GR replacement once its joiner has joined completes
forward, not by restoring the permanently lost predecessor. Before join it rolls
back the new allocation while retaining the lost member and affirmative loss for
a fresh `replace-member` after cleanup. A pre-existing rollback owner whose
joined replacement is before native/runtime shutdown (empty, handoff, drain, or
runtime-stop without a stop receipt) is converted to forward completion after a
fresh ONLINE, same-group observation; it does not stop that replacement. A native
leave checkpoint or persisted runtime-stop receipt instead retains exact rollback
cleanup, preserving the old member's loss fence. A queued replacement can then
restore the missing replica. After forward completion, a queued request
for the removed predecessor fails explicitly because its target no longer exists;
another replacement is unnecessary.

Cancellation also settles a replacement whose placement was refused after
planning. Desired resources, replica count and version are not evidence that a
runtime was deployed. A durable journal distinguishes never-submitted plans and
authoritative placement refusal from requests whose outcome is unknown. Negative
inventory alone never settles an unknown submission. Matching positive backend
reservations are adopted before exact cleanup; retained service IDs, unresolved
import intent, deployment/stop receipts or initialized native state prevent the
unprovisioned-allocation shortcut.

An unknown import reports `ReplacementWaiting=True`, reason `ImportOutcomeUnknown`,
with the exact runtime/volume names to inspect. Cleanup keeps its owner, frozen
plan and token while a reservation can still arrive, and re-observes without
creating duplicates. This can remain pending after an ambiguous submit or a
control-plane crash inside submission, including a partial batch. Legacy frozen
plans without a durable submission journal are conservative too. If the provider
cannot establish a terminal outcome and some reservations never appear, automatic
cleanup cannot safely finish; do not clear internal state or delete tokens to
bypass that uncertainty.

Older released cancellations may already have erased their import plan before
the control-plane upgrade. For that legacy rollback checkpoint, cleanup inventories
the named member runtime and volume before deleting credentials: visible owned,
fully materialized reservations return to exact fencing/deletion, inventory errors
retry, and observed absence permits the released cleanup behavior rather than a
permanent owner wait. An importing-only or partially materialized visible object
retains the owner with a reason naming the exact reservations. Let those platform
imports finish, or remove the exact owned objects on the platform; cleanup
re-observes and continues without a control-plane restart. It never reconstructs
or submits the erased import.

**Legacy limitation:** a create whose reply was lost on the older control plane
may still publish *after* that absence observation and cancellation completion,
as an unowned/orphaned application or job. After upgrading/resuming such a cancel,
inspect the platform for the named member runtime and volume (including late
arrivals); cancellation completion is not proof that the old server-side create
cannot still arrive. Verify ownership before platform cleanup.

For a provisioned but unadmitted rollback member without a recorded native UUID,
strict cleanup requires a completed exact runtime fence and full survivor UUID-set
convergence with no extra member in any state. Fence completion is retained across
runtime deletion; expiry of its backend Stop receipt afterward does not erase it.
Fresh runtime absence/stopped-incarnation and native proofs still gate cleanup.
Dokploy can persist stopped intent for an imported, never-deployed application
after confirming native service absence, without issuing a native start or stop.
That exact undeployed application is permanently fenced against Deploy, Start
and Restart, including after receipt completion and backend reconstruction.
Complete exact cleanup before allocating a new application; ordinary deployed
Stop/Start remains reversible.
An extra RECOVERING or UNREACHABLE native row still blocks deletion.

Read-only health scans, including PXC's independent GTID continuity sweep, do not
dial agents intentionally retired at the stop/delete/credential checkpoints.
They still observe infrastructure and report native/agent unavailability, never
health or removal proof. The PXC sweep retains unavailable retired identities in
its quorum denominator; fresh write-relevant history comparisons remain unchanged.
This prevents a withdrawn discovery name from exhausting the shared observation
budget before cleanup can read healthy survivor storage. Fresh receipt, ownership
and native survivor/identity proofs still gate every destructive retirement step.

A cancellation acknowledgement/Cancelled queue result is not proof of finished
recovery: inspect native membership, cluster health, cleanup and durable recovery
ownership before retrying replacement or agent rollout.
The proof does not establish that native cached senders have been destroyed.
On confirmed loss, backend Stop can already withdraw the predecessor's discovery
name before this proof; decoupling fencing from discovery lifetime remains under
investigation. Automatic confirmed-loss replacement remains experimental/off
by default.


During PXC replacement or scale-in, a retiring member retains its own local
Galera peer identity in its configuration until resource cleanup completes,
including reloads after mysqld stops. It is excluded from other members' Galera
join peers and from proxy routing. This keeps strict agent validation valid
without re-admitting the retiring member. A control-plane update can resume
an older in-flight retirement blocked by a missing local peer; no member-agent
upgrade or validator relaxation is required.
Before a donor/seed retires, its logical donor references move to a healthy
already-admitted survivor, never to an unproven joiner. This also repairs stale
donor references in an existing stopped-retirement checkpoint.

A timed-out or blocked empty-join certificate cannot starve an already
irreversible old-member retirement, including after the queue operation fails.
The native retirement resumes under its original durable ownership; the historical
queue result remains unchanged. The joining member stays unrouted while final
membership is re-probed using the same admission, evidence and bounded remedies.
If the probe agrees on current SID mapping but copied unique frozen history
remains, certification stays blocked and that member remains unrouted. Cleanup
releases its owned controls and leaves explicit full acknowledgement, trusted-source
restore and deletion available. A full may acknowledge the history under the
current-accounting rules; it does not silently certify or route that member,
erase its unique data, or repair mixed native mapping.

PXC cluster-traffic certificate rotation is an **offline exception** to normal rolling maintenance: all data members stop, replace the dedicated traffic CA and shared traffic leaf/key, and recover using the full-outage position rules below. Reformed members reject credentials signed by the old traffic root. Plan database downtime and verify recovery readiness first. SQL and agent trust remain separate from the traffic CA. Fence a compromised member's secret/network access before distributing replacements; shared traffic trust has no independent per-member revocation. Ordinary membership changes do not rotate the traffic identity or require this TLS outage.

Retry a wait/observation, not an already accepted mutation. Inspect the operation ID and conditions after interruption. A cancelled or failed operation does not necessarily undo data or desired-state changes.

Group clone intents are bound to the configured donor, version and recovery receipt. A lost CLONE reply is an unknown outcome, not permission to resend the destructive statement or interrupt an active copy. Before restarting after a lost reply, the agent observes a newer matching native operation that is completed or has finished file synchronization and is ready for restart. If that observation is unavailable, the intent remains pending rather than forcing a restart. Recipient restart uses a fresh administration pool, and receipt finalization still requires matching native completion. Interrupted replay can resume that operation's native restart phase; a stale completion, active copy, failed clone or uncorrelated legacy intent cannot satisfy the pending receipt. Existing members still require explicit recovery-clone authorization.

Pending-receipt replay treats a failed SQL probe as unavailable evidence, not proof that the recipient process exited. Recovery may start an unreachable recipient only when its supervisor has confirmed process exit; otherwise the operation remains pending without stopping a potentially active clone.

Clone failures from updated agents include a fixed stage category in operation
errors/events, such as `stage=authorization`, `stage=donor-probe`,
`stage=native-clone` or `stage=receipt-recovery`, plus the native MySQL error
number when available. Native message text, SQL, credentials, paths, peer
addresses and log tails are not included. A stage identifies where this request
failed, not whether an earlier CLONE was applied; preserve native receipt and
progress evidence before recovery. Existing agents need an updated executable
to emit these diagnostics; a control-plane-only update cannot add them.

## Upgrade

The **Upgrades** tab selects the current engine driver's offered paths; MySQL and PXC have separate version/artifact catalogs. Minor upgrades use the managed rolling order. The supported 8.0→8.4 major path requires a recent successful **current-version** backup validated by the provider. Test that backup and review schema/application compatibility before starting. An arbitrary old successful backup shown in the UI is not proof of eligibility.

Group Replication upgrades secondaries before moving the primary. A newer member can remain read-only during mixed-version membership; do not force lower-version joins or use cross-major clone as an upgrade technique. PXC uses its own Galera-compatible path and waits for eligible members before advancing. Follow per-member versions and the operation, not only the desired version.

Downgrades and engine driver conversion are rejected. Rollback requires a tested compatible pre-upgrade backup and independent recovery plan, not starting old binaries against an upgraded dataset. Keep backup objects and sealed account provenance until the upgraded workload is accepted.

## Writer loss and quorum loss

A MySQL group elects a new primary natively while a majority remains; a PXC Primary component keeps eligible members and ProxySQL moves the routed writer. Established majority failover does not require the control plane to elect a writer. This does not guarantee uninterrupted client sessions or identical behavior for every network partition.

MySQL minority writes can block, then fail after the configured unreachable-majority timeout and read-only exit. PXC non-Primary members reject reads and writes (typically error 1047) and must leave routing. Never interpret a timeout as proof that a write did not commit. Use unique application request identities and inspect outcomes before non-idempotent retries.

Do **not** force `pc.bootstrap=YES` merely to clear a health condition. It can create a second Primary component during a partition. Minority recovery requires explicit operator authority and evidence that the selected survivor has the highest committed position in the same Galera history. The supported action refuses an existing Primary component, fences the exact missing owned members and waits for durable fencing completion before authorizing one survivor. Missing or conflicting evidence blocks recovery; there is no data-loss bypass.

### Explicit PXC minority recovery

The PXC-only **Recovery** tab requires cluster update permission and an advertised `recover-quorum` operation. In Degraded/Error state, open **Recover quorum**, read the danger warning and type `all-absent-members-fenced` before submitting. The confirmation authorizes fencing; it does not replace the provider's own fencing or position checks.

The corresponding REST action is `POST /api/v1/clusters/{cluster}/mysql/recover-quorum` with the exact body:

```json
{"confirmation":"all-absent-members-fenced"}
```

The CLI command is `karactl -n NS mysql recover-quorum CLUSTER -f recovery.json` with that body in `recovery.json`; follow the CLI's explicit destructive-action confirmation. The response is an accepted Operation, not proof of recovered quorum. Follow its ID in Operations and verify Primary/Synced/readiness, the expected member count and application contents. A transport timeout does not cancel the operation. Do not submit or manually bootstrap another member while recovery is pending.

Full-outage recovery below compares stopped members' recovered positions and is distinct from this live-minority action.


## Confirmed volume loss

By default, MySQL Group Replication and PXC do **not** automatically replace
a member after confirmed loss of its initialized volume. The cluster stays
Degraded with `VolumeReplacementSafe=False`, reason `AutomaticReplacementDisabled`,
and a message directing the operator to verify healthy surviving members, then run:

```sh
karactl clusters replace-member CLUSTER MEMBER --wait
```

A member whose runtime service disappeared, was imported again by runtime
recovery and whose initialized volume was then confirmed lost no longer blocks
operations: replacement first deletes the re-imported runtime by its recorded
identity and waits for its confirmed absence, then proceeds as for any other
confirmed-lost member. With a v0.4.7–v0.4.11 control plane, such a member
remained at an unjoined stage and the all-members-joined claim gate kept even
explicit replacement and other operations `Pending` indefinitely; see
[the known issue](../limitations.md#mysql-service-and-volume-loss).

When instance inventory reports NotFound and the persisted runtime identity is
confirmed deleted, status reports `MemberRuntimeAbsent`, naming the member,
rather than failing cluster observation. On Zerops this requires a direct
lookup of the recorded service ID; omission from hostname inventory is not
proof. Stale native/agent replies supply no health, writer, GTID-quorum,
maintenance-survivor, full-outage bootstrap-seed or clone/SST donor evidence;
full-outage reformation waits while any member's runtime is absent or
unverifiable, and re-proves the selected seed's runtime identity immediately
before bootstrapping it or recording the formation formed. Absent members
remain in the quorum denominator.
Read-only PXC continuity checks within one reconcile pass share that pass's
identity proof; a deletion after it is seen by the next pass or any mutating
action, and no continuity boundary is certified past the proof.
A queued replacement can still be claimed once existing maintenance settles;
survivor, quorum and storage-safety checks remain mandatory. Authentication,
identity mismatches and transient API failures still fail observation.
PXC replacement does not require a status reply from an identity-confirmed
absent target, even when its storage is retained. Every other data member must
have a freshly verified runtime identity and be Synced in the Primary component;
only a proven present survivor can be pinned as SST donor. An unavailable peer
or identity lookup keeps replacement waiting without allocating a joiner.

A queued `replace-member` waits for the current replacement or other native
maintenance to settle; queue admission does not interrupt that owner. Inspect
the operation's message for the waiting reason (including the replacement owner
and stage), and use `karactl clusters get CLUSTER` to inspect the cluster status
message and conditions for the underlying maintenance blocker. The queued
operation starts automatically once the current owner settles; do not submit
duplicate replacements while it waits.

**Historical v0.4.7 known issue — fixed in v0.4.9:** cancelling confirmed-loss
GR replacement could leave the serving cluster stuck waiting for its lost
predecessor. In v0.4.9 a joined replacement completes forward; before join,
cancellation rolls back the allocation and retains loss for a fresh replacement.
Cancellation acknowledgement is not completed recovery. See
[the historical issue](../limitations.md#mysql-gr-lost-member-cancellation) and
[current retirement/recovery guidance](#gr-retirement-and-legacy-recovery).

Explicit replacement is unchanged and retains the native safety checks below.
Expect occasional multi-second commits while the replacement joins. A node
failure can also cause periodic stalls for several minutes (on Dokploy; a
container failure causes a single stall), as can
withdrawal of a lost member's name during replacement while a surviving member
still runs an agent older than v0.4.11
([known issue](../limitations.md#mysql-gr-stalls-after-member-failure));
a commit that times out may still have been applied (see
[client errors during rollout and replacement](#agent-rollout)).
While a confirmed-lost member awaits explicit replacement, new rolling
version/resource/parameter/proxy changes are deferred without taking maintenance
ownership, so the replacement operation remains claimable. This also holds when
runtime recovery re-imported the member's runtime before its volume was confirmed
lost; replacement retires that re-imported runtime. Its recorded runtime identity
must first be deleted and confirmed absent before operation admission is released.
Runtime recovery never restarts a confirmed-lost member, so its stopped agent may
never answer again. If that agent cannot be reached at all (an HTTP error is an
answer), the volume keeps its recorded identity, the exact recorded runtime is
platform-stopped or gone, and the agent has not reported the volume intact since
the loss, the persisted loss evidence suffices to delete exactly that runtime
(never the volume). Otherwise the agent must itself confirm the loss; while its
runtime runs but the agent is unreachable, replacement waits.
If the member's own agent later reports the recorded volume intact, the loss stays
latched (it is never cleared automatically) and the runtime is not fenced
automatically; the member's `VolumeReplacementSafe=False` message names the
contradiction. Inspect the volume; to proceed with `replace-member`, delete that
member's runtime on the platform, after which its fence records the absence
without deleting anything further.
A member whose runtime cannot be fenced (for example an unknown runtime identity)
keeps only operation admission held; other members' recovery and full-outage
re-formation continue. Existing
rolling owners, orphaned rollout-drain settlement and active replacement still progress.
Automatic add-before-remove replacement is experimental and requires
`KARAKORAM_MYSQL_AUTO_REPLACE_LOST_VOLUMES=true` in the control-plane environment
and a control-plane restart (default `false`; invalid non-empty values fail startup).
Testing observed GR quorum loss after an automatic confirmed-loss replacement;
the cause is not yet known. This opt-in covers both GR and PXC, not other engines.

An unreachable agent, storage API failure or unknown mount is not confirmed
loss and never authorizes an empty data directory. `VolumeLost` / `VOLUME_LOST`
keeps the cluster Degraded while evidence or replacement is pending.
An identity-conflict status is not affirmative loss evidence: restoring the
original retained volume after such a conflict does not authorize replacement.
Confirmed-lost predecessors cannot restart/rejoin while replacement is pending.
Their absence does not block disk-growth preflight or PXC capability negotiation;
survivors, the new joiner and deployed proxies must still negotiate certification.

- GR requires fresh ONLINE observations of every survivor in the configured
  group, a writable primary and a survivor majority of configured membership.
  A donor's executed GTIDs must contain the lost member's last known persisted
  set. Missing survivor GTIDs/group identity or an observation error refuses
  automation. Older agents without the group-name observation must be upgraded
  before this new automatic recovery can be admitted.
- PXC requires a Primary component, every survivor Synced/ready/connected, one
  state UUID and a configured-member majority. A latched history divergence or
  absence of an SST donor containing the lost member's last known GTIDs refuses
  automation. A lost seed/pinned donor is re-pinned to a qualified survivor;
  existing joining-member certification still fences SST and routing.
  A survivor withdrawn by an agent rollout is not an eligible donor or writer;
  settle its drain before replacement admission.
- Replacement creates a new member/storage identity before retiring the old
  one. ProxySQL acknowledges exclusion of the lost member, its exact runtime
  is fenced, and surviving native membership must confirm removal. No live
  database observation of the lost member is required, and its old runtime is
  never initialized on an empty volume.
- `single` is refused because there is no retained replica. Recover original
  storage or restore a backup into a new cluster; ordinary retained-volume
  runtime restarts still cause singleton downtime.

When opted in, inspect the precise status reason and queued operation.
Reconciliation reuses one deterministic operation ID and does not requeue
terminal operations. After resolving a terminal failure, inspect retained data
before requesting managed replacement again. No automatic `pc.bootstrap` or
`recover-quorum` is introduced.
Read-only runtime/storage discovery shares the bounded MySQL observation pass
with native health and agent status; it does not add a timeout per member.
Replacement admission still obtains fresh surviving-data proof before queueing.

Runtime recovery discovers loss before orphaned rollout-drain settlement. If the
withdrawn member itself is confirmed lost and its rollout owner is terminal or
missing, settlement releases only the drain ownership, without waiting for native
health or readmitting that identity. Confirmed loss keeps it out of proxy routing;
the next reconciliation can queue replacement only when automatic replacement
is enabled. Otherwise request explicit replacement after verifying survivors.
A live rollout owner retains its
drain until the serialized operation completes or terminates.
This is distinct from retained-data full-outage re-formation below.
See [ADR 0067](../adr/0067-mysql-lost-volume-replacement.md).

## Full-outage recovery

All members must be stopped/fenced before choosing a seed. Recovery fails closed if evidence is missing or incompatible; do not choose the first reachable member.

PXC recovers automatically after all its members stop or restart together:
agents hold `mysqld` stopped instead of joining without a Primary component, the
control plane starts platform-stopped runtimes and then re-forms the cluster;
see [whole-member restarts](#whole-member-restarts-and-platform-stopped-pxc-runtimes).
This requires a v0.5.0 control plane and agents on every member. Earlier
releases did not recover ([known issue](../limitations.md#pxc-full-outage-does-not-recover)):
restarted members repeatedly aborted ordinary joins (MySQL logs repeat
`[WSREP] Starting replication` followed by `[MY-010119] Aborting`) and status
could show every member `UNREACHABLE`. Data on the members is not changed by this.

Do not run `karactl mysql recover-quorum` or bootstrap a member by hand for this
full-outage case: choosing an older position can discard recent transactions.
While members still run older agents, use the tested retained-volume recovery
with the original data volumes intact:

1. Suspend the cluster, retaining its data volumes and backups:

   ```sh
   karactl -n NS clusters delete CLUSTER --keep-volumes --keep-backups --wait --yes
   ```

   Confirm the cluster is `Suspended` before continuing. Do not omit
   `--keep-volumes`.
2. Resume it:

   ```sh
   karactl -n NS clusters resume CLUSTER --wait
   ```

   Karakoram stops every member, recovers each member's position, bootstraps
   the most advanced member and rejoins the others. In the test, every member
   was stopped about two minutes after resume and end-to-end recovery took
   about ten minutes. These measurements are not timing guarantees.
3. Confirm the cluster is `Ready` and verify your data before returning normal
   application traffic.

This recovery was tested with real PXC 8.4.11-11.1 agents after a graceful
whole-cluster stop reproduced the join crash loop, and with the control-plane
cleanup/resume path. Restoring the latest backup into a new cluster remains
the fallback. See [the known issue](../limitations.md#pxc-full-outage-does-not-recover).
The internal selection rules below explain the managed recovery; they do not
authorize manually choosing a bootstrap member.

For a previously formed GR cluster with equal GTID histories and complete,
valid stopped-member identity evidence, the control plane automatically re-forms
the group after a whole-group outage, such as power loss or all nodes rebooting.
The same path supports suspending and resuming a GR cluster that keeps its
volumes (`karactl clusters delete --keep-volumes` + `karactl clusters resume`).
The v0.4.3 correction to the offline-probe timeout is control-plane-side, with
no agent change required. Whole-group recovery and retained-volume suspend/resume
were live-verified on Nomad with three GR members and exact data checks.
The PXC/Galera re-formation path has test coverage, but that does not establish
a recovery-time guarantee.

| MySQL Group Replication | PXC / Galera |
| --- | --- |
| Observe every member's offline executed GTID set and data identity | Recover every stopped member's Galera state UUID and sequence number using redo recovery |
| Select a member whose GTID set is a superset of every other member | Require one common state UUID, then select the highest recovered sequence number |
| Incomparable sets or missing observations block re-formation | Missing observations, conflicting UUIDs or unusable positions block bootstrap |
| Bootstrap only that seed, then join the others normally | Mark only the selected seed safe, bootstrap with its recovered position, then rejoin the others |

After a crash, `grastate.dat` often contains sequence `-1`; `safe_to_bootstrap` alone cannot rank data freshness. Graceful suspension uses the same evidence-based resume policy rather than assuming shutdown order. An ordinary PXC restart also recovers its local position before rejoining; it must not turn stale bootstrap intent into a new independent cluster. Bootstrap authorization is bound to a formation epoch, preventing an old desired configuration from replaying bootstrap.

### Whole-member restarts and platform-stopped PXC runtimes

A PXC member whose container restarts (host reboot, platform maintenance, or a platform stop followed by a start) does not relaunch `mysqld` on its own. Its agent records a durable start hold with the last `grastate.dat` position and reports the member stopped, with a status message such as `PXC member held stopped after agent restart: awaiting control-plane rejoin admission or full-outage bootstrap`. Without the hold, a member joining while no Primary component exists aborts and restarts indefinitely, so the control plane never observes every member stopped.

- **Others still Primary:** the control plane releases the held member when at least one other data member is Primary and Synced. It then rejoins through IST or SST as after any restart.
- **Every member restarted or stopped:** no Primary component exists, so the control plane does not release any join. Once every remaining data member reports `mysqld` stopped, it runs the evidence-based re-formation above: fence, recover each position, bootstrap the highest, then rejoin the others. Platform-stopped runtimes are started again first (see [externally stopped member services](../operations.md#externally-stopped-or-deleted-member-services)), including while re-formation is observing members.
- **Lost members:** re-formation neither waits for nor rewrites a member with a confirmed lost volume (for example one awaiting `replace-member`) that provably is not running; such a member is never restarted. A retiring member is not left out this way, even once its runtime stop has completed or its runtime is gone: until it is removed from the cluster it is a membership change in flight (see below). This applies to both PXC and Group Replication. Without the left-out members, re-formation proceeds only when the remaining initialized members are a strict majority of the data members **and** the selected seed's executed GTID set contains each confirmed-lost member's last recorded set (for PXC, whose recovery reports only a sequence number, the seed's last recorded online set). A majority alone is not proof: a group that shrank as members left cleanly commits with a majority of its current view. If either check fails or a set is unknown, re-formation waits with `GroupReformationBlocked=True` (`ReformationMajorityLost`), naming the member and the reason. `recover-quorum` does not apply because no survivor is running; restore a verified backup into a new cluster.
- **A loss flag is not proof of a stopped member:** before leaving out a confirmed-lost member, re-formation also requires fresh platform proof that it cannot still run or commit: its lost-runtime fence has completed, or its exact recorded runtime is stopped or gone. Otherwise it waits with `GroupReformationBlocked=True` (`ReformationMajorityLost`) naming the member and its runtime state; stop or delete that runtime, or restore a verified backup into a new cluster.
- **Membership changes in flight:** automatic full-outage recovery requires that no membership change is in flight: no member mid-join (for example a `replace-member` or scale-up joiner that has not joined) and no member retiring at any stage (handoff, drain, leave, stop, delete or credentials cleanup) until it is removed from the cluster. Such a member may hold history, still be the writer or still belong to the cluster's membership, so it is never left out, and full-outage detection does not start while it exists. Instead the cluster waits with `GroupReformationBlocked=True` (`ReformationMembershipChange`) naming each member and its stage. The condition is reported only when every other remaining data member was observed and none is `ONLINE`; failed observations alone do not raise it. Restore a verified backup into a new cluster; cancelling the in-flight `replace-member` or scale operation completes only once the surviving members are back online.
- **Unreachable members:** while no joined data member answers, status reports `DataMembersReachable=False` (`AllDataMembersUnreachable`), with each member's runtime state. Members that are still being created, restored or joined, and confirmed-lost, removing or retiring members, are not counted; the condition is not reported while the cluster is Creating. Runtime recovery errors name the member they concern.

An explicit start of `mysqld` through the agent's process control or the control plane's bootstrap admission clears the hold. Configuration pulls do not. Platform readiness treats a held member like any other stopped member, so redeployments complete and the control plane then releases or re-forms it. An agent running the old behavior relaunches `mysqld` in join mode as before. A control plane running the old behavior releases held members without checking for a Primary component, so upgrade the control plane first.

Offline GTID/identity and Galera position recovery are native operations, not
four-second health observations. GR probes have a **60-second total** control-plane
and agent budget; the agent permits **40 seconds for private-server startup and
recovery**, leaving the remaining total budget for observation and graceful
shutdown. Galera recovered-position probes retain their **180-second** budget.
These are fixed native-route limits, not RAM-scaled guarantees. Up to three members
are probed concurrently after every member passes cheap deployed/stopped checks.
A failed native probe does not prevent the other probes completing. A blocked
sweep backs off in memory for 15 seconds, doubling to five minutes; success or a
change of recovery state/epoch resets this throttle. Restarting the control plane
also clears the throttle, but never supplies missing evidence.
The operation remains cancelable and does not inherit
the read-only reconciliation sweep's shared observation deadline. These budgets,
prechecks and retry throttle also apply to retained-volume suspend/resume and
PXC traffic-TLS re-formation. Slow disks or extensive crash recovery can still
exhaust the budget; blocked conditions identify unavailable,
invalid or timed-out members without exposing native error payloads. Every member
must supply valid evidence in the same sweep before seed selection; partial
observations never authorize bootstrap or substitute for fresh evidence on retry.

Control-plane mutations are serialized by namespace and cluster name, including
access changes, reconciliation, operations and cluster cleanup. A slow native
recovery probe holds only that cluster's mutation gate; access changes and
operations for unrelated clusters can proceed. Waiting for this gate honors the
caller's context deadline. Idle gates are removed after their last holder/waiter
leaves.

Backup-object deletion has separate coordination: retained-backup deletion,
live-cluster backup deletion and repository cleanup exclude each other and active
control-plane backup/restore steps, including clones reading another cluster's
sealed backup credentials. Backup/restore steps can otherwise run concurrently.
This is in-process coordination, not an S3 transaction or a lock on asynchronous
agent uploads. Existing incarnation-scoped repository paths and backup/restore
admission still apply; do not delete storage objects manually during recovery.

PXC state transfer uses upstream SST behavior rather than custom keep-list overrides. Managed data-identity tracking permits UUID regeneration only for an explicitly authorized state transfer and records the accepted identity after Synced state. Re-formation/restoration may explicitly reset a stopped joiner's own dataset for SST; an arbitrary identity mismatch is not permission to erase or initialize it. This is distinct from independent [backup restore](backups.md#offline-restore-and-clone), which creates new replication history.

If recovery is blocked, preserve all remaining data and position evidence, isolate application traffic and resolve the missing observations or recover from a verified backup. Never reset GTIDs, invent a Galera position or edit bootstrap flags across multiple members to force a green status.

### Group Replication bootstrap epoch consumed

`GroupReformationBlocked=True` with reason `BootstrapEpochConsumed` means the
selected seed durably claimed its bootstrap epoch but is not observed as an
`ONLINE` primary. The claim is recorded **before** enabling bootstrap or sending
`START GROUP_REPLICATION`. It is an at-most-once safety receipt, not a successful
join receipt. Even a rejected enable statement can therefore consume an epoch.

An HTTP 503 from `/v1/mysql/bootstrap` does not prove that Group Replication never
started. The same response covers native configuration/permission errors, a lost
START reply, failure to clear the bootstrap flag, and failure while observing or
recording an ONLINE join. An OFFLINE snapshot or zero currently ONLINE members
does not establish that no group previously formed. Do not retry bootstrap on a
different member, decrement the identity epoch, edit managed flags, or use the
PXC-only `recover-quorum` action for this condition.

Corrected data-member agents return a bounded, credential-redacted native error
on bootstrap and start-group failures. Inspect the `ReconcileError` event for the
MySQL error number/message and, when available, recent relevant entries from the
managed `mysql-error.log`. The log excerpt is explicitly historical and may
predate the request; it is not proof that a particular statement executed.
Unavailable logs do not suppress the primary error. The safety condition remains
`BootstrapEpochConsumed`; it does not authorize another attempt. Existing agents
need replacement through supported lifecycle to gain these diagnostics; a
control-plane-only update cannot add them retroactively.
Native messages mentioning recovery credentials, password/identity statements or
key/certificate material are omitted as whole records, including continuations,
even when the credentials differ from the current configuration. Error **3972**
(`ER_GROUP_REPLICATION_PASSWORD_LENGTH`) instead renders a trusted static
explanation: the recovery credential exceeds MySQL's **32-character** maximum;
the raw message is never exempted from credential filtering. Log excerpts
accept only complete timestamp-delimited GR/GCS/XCom/recovery records carrying a
MySQL error code; a leading partial record in the bounded file window is skipped.

Preserve native error logs, effective GR/listener/TLS variables, member identities
and executed GTIDs before recovery. For a previously formed group, fence/stop all
members and use the full-outage evidence requirements above; automatic all-offline
recovery requires the recorded formation to have completed. Retained-volume
suspend/resume also collects every member's stopped, initialized identity and
offline GTIDs before selecting a seed. Neither is an unconditional epoch reset.
Missing observations require resolving the cause or recovering a verified backup.

For a **disposable, never-formed create with no application data**, preserve the
diagnostics, correct the native startup cause, then use owner-authorized normal
delete and fresh create with corrected control-plane/member artifacts. This is
the supported clean recovery, not in-place retry of a consumed epoch. Mere
deletion/re-creation with unchanged artifacts/configuration is not a native fix.

New MySQL clusters generate a 32-character random `kk_repl` credential, matching
the native `START GROUP_REPLICATION` recovery-password limit in MySQL 8.0/8.4.
Older control planes generated 40 characters, causing native error 3972 before
Group Replication could form. Updating the control plane corrects generation for
fresh clusters, but deliberately does not truncate stored credentials: those
must continue matching already-created SQL accounts. A disposable cluster that
has consumed its epoch with error 3972 therefore needs delete and fresh create
after the corrected control plane is deployed; updating agents alone is not a
repair of its existing credential or epoch.

For an already blocked initial GR formation with an overlong stored recovery
credential, `BootstrapEpochConsumed` now explicitly reports the 32-character
limit and directs operators to delete/recreate only disposable never-formed
clusters, preserving valuable data instead. No account rotation or epoch reset
is attempted merely because current members are OFFLINE: that snapshot cannot
prove no group ever formed.

There is one safe automatic migration boundary: conversion of an existing
**single** MySQL member to Group Replication. Before publishing adoption, the
control plane persists a new 32-character recovery credential if the old one is
overlong. Applying the new configuration detects its changed credential hash
and restarts the sole member with protected startup SQL that executes
`ALTER USER`. Only after that configuration is acknowledged does formation
perform its adoption restart and first GR bootstrap. A control-plane crash
before adoption state is saved reuses the persisted replacement; replay does
not generate another value.
This does not alter formed GR clusters or reopen consumed multi-member epochs.

If the create may contain valuable data, retain its volumes and seek
evidence-based recovery instead; there is no public Group Replication
`reset-bootstrap-epoch` action. Updating only the control plane cannot undo an
agent's durable claim or change its native renderer. The v0.4.7
[agent rollout](#agent-rollout) requires completed formation and cannot repair
an unformed or consumed bootstrap epoch.

### Native startup and agent connectivity

MySQL/PXC agent connectivity reports a successful authenticated agent status
probe independently of native database readiness. A connected agent can still
have an UNREACHABLE/unhealthy database. `NativeObservationFailed=True` reports
the first available structured native status failure, including a bounded,
sanitized recent server/WSREP error-log excerpt on corrected member agents.
The excerpt can predate the request and is not proof of a particular bootstrap
attempt. Sensitive records and their continuations are omitted as a whole.

Configuration reload is synchronous and can wait for authenticated local SQL
and, on PXC, eligible Galera state. A caller deadline can expire before the
agent's native startup budget; that does not establish a DNS, TCP or TLS failure.
Preserve the native error log and compare authenticated agent status separately
from database health before changing listener policy or attempting recovery.
These diagnostics do not reset bootstrap receipts or authorize re-bootstrap.

Configuration application uses the engine-action request budget rather than
the four-second status-observation budget, while retaining caller cancellation.
Galera launchers persist bootstrap/rejoin receipts using ordered file/directory
`fsync` (`sync PATH`), not filesystem-wide `syncfs` (`sync -f PATH`), which some
unprivileged volume environments reject. Persistence failure still prevents
native startup; no receipt or durability check is bypassed.
Before MySQL/PXC configuration/startup proceeds, every directory from the managed
configuration/run and native data directories through the mounted volume root is
fsynced, including existing ancestors. Managed configuration
and identity files retain their file-fsync, atomic rename and parent-fsync
publication. Native data-file durability remains the database's initialization,
transaction/recovery and shutdown contract; receipt persistence is not a
replacement for database flushing or a filesystem-wide data backup.

If an older launcher created a bootstrap receipt and then failed to persist it,
do not remove that receipt or assume bootstrap is safe to repeat. A disposable,
never-formed create should be deleted and recreated with corrected member
artifacts after preserving evidence. Valuable data requires the normal fenced,
evidence-based recovery procedure.
