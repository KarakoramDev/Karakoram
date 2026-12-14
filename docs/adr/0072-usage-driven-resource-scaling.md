# 0072 — Usage-driven resource scaling with automatic application

Status: Proposed for v0.6.0; builds on [ADR 0004](0004-declarative-reconciliation.md), [0014](0014-built-in-monitoring.md), [0031](0031-engine-component-model.md), [0040](0040-agent-interface-mcp.md), [0057](0057-fleet-operations.md), [0058](0058-control-plane-resilience-and-signals.md), [0069](0069-proxysql-serving-scale-and-resource-changes.md) and [0070](0070-agent-heartbeats-and-platform-read-budget.md)

## Context

[Zerops](https://zerops.io) vertically autoscales each runtime's CPU and RAM within the component's `minCpu`–`maxCpu` and `minRam`–`maxRam` bounds; mounted Local Storage capacity follows `maxDisk` and can grow but not shrink ([clusters](../clusters.md#resources-and-autoscaling), [Zerops resources](../zerops.md#resources-and-autoscaling)). That covers memory used by processes that read their allocation at run time. It cannot help where an engine fixes a memory setting at start, derived from the **desired spec** rather than the live allocation:

| Engine | Setting derived at start | Source bound | Code |
| --- | --- | --- | --- |
| [Elasticsearch](https://www.elastic.co/elasticsearch) | Equal Xms/Xmx: 40% up to 4 GiB, else 50%, 512–31744 MiB | `minRam` | `internal/engine/elastic/sizing.go:15`, `config.go:228,241` |
| Kibana | Node.js old-space cap 60%, ≥ 512 MiB | `minRam` | `sizing.go:31`, `config.go:258` |
| Logstash | Equal heap 50%, ≥ 384 MiB | `minRam` | `sizing.go:34`, `config.go:285` |
| MySQL GR / PXC | InnoDB buffer pool `max(128 MiB, min(ram/2, ram − 768 MiB))`, 768 MiB cap for clustered ≤ 2 GiB; GR message cache ≥ ¼ pool; Galera cache fixed 128 MiB | `minRam` | `internal/engine/mysql/config.go:156-166,198`, `internal/agent/mysql/group.go:67-69` |
| [MongoDB](https://www.mongodb.com) | WiredTiger cache `max(0.25, 0.5 × (maxRam − 0.5))` GiB; PBM Go memory limit from `minRam` minus cache | `maxRam` (cache), `minRam` (PBM) | `internal/engine/psmdb/config.go:396`, `psmdb/pbm/memory.go:25-40` |
| [Neo4j](https://neo4j.com) | Heap 40%, page cache 25%, 64-MiB steps | `minRam` | `internal/engine/neo4j/options.go:59-83` |
| [RabbitMQ](https://www.rabbitmq.com) | Total memory, 60% watermark, disk-free limit `max(0.5 GB, minRam)` | `minRam` | `internal/engine/rabbitmq/config.go:329` |
| [Weaviate](https://weaviate.io) | `GOMEMLIMIT` 85% of `maxRam`; `GOMAXPROCS` from `maxCpu` | `maxRam`, `maxCpu` | `internal/engine/weaviate/config.go:57` |
| [PostgreSQL](https://www.postgresql.org) | Nothing: `shared_buffers` and related settings are PostgreSQL defaults unless set in options | — | `internal/engine/postgres/options.go:80` |
| Keycloak, Temporal, [OpenBao](https://openbao.org) | Admission floors only | — | engine `provider.go` validation |

Consequently a JVM whose heap is exhausted, a full MySQL buffer pool or a saturated WiredTiger cache does not improve when Zerops grants more RAM; the extra memory becomes page cache at best. Fixing it requires an operator to notice, choose new bounds and submit a resource change, which rolls members through restarts gated by readiness and, for clustered engines, quorum ([clusters](../clusters.md#resources-and-autoscaling), ADR 0057). Disk is the other recurring incident: growth is supported on Zerops, but nothing grows a volume before an engine hits its flood-stage watermark, disk alarm or `ENOSPC`.

Stateless components have the opposite problem. Their container count is fixed: Karakoram pins platform minimum and maximum container counts to the desired replica count (`internal/engine/runtime.go:166`), because every instance needs Karakoram configuration and engine admission. A busy APM Server, Logstash pipeline or PostgREST service only grows when an operator raises `replicas`.

[Nomad](https://developer.hashicorp.com/nomad) and [Dokploy](https://dokploy.com) have no vertical autoscaling at all. Nomad reserves `MemoryMB` from `maxRam` (`internal/infra/nomad/render.go:51-55`); Dokploy sets Swarm reservation from `minRam` and limit from `maxRam` (`internal/infra/dokploy/backend.go:426`). Neither supports volume growth ([providers](../providers.md)). Every change replaces the task.

The signals already exist in part. Agents export shared process/RAM/disk series and engine catalogs (ADR 0014), the control plane scrapes every 30 seconds and retains 24 hours of samples ([monitoring](../monitoring.md)), agents push heartbeats with native observations (ADR 0070), the Elasticsearch agent reads cgroup `memory.events`/`memory.max` (`internal/agent/elastic/memory_pressure.go:144-193`) and detects Kibana heap exhaustion (`internal/agent/elastic/engine.go:184`, `heap_exhaustion.go:22`). None of this feeds a decision.

The requirement is **automatic application** of bounded, attributable resource changes through the existing safety machinery, not a dashboard of advice. Every change that moves a start-time setting costs a restart per member; the design must make that cost explicit and bounded rather than assume it is free.

## Decision

### Policy shape

Add an optional `spec.resourcePolicy` to `ClusterSpec`, absent by default (equivalent to `mode: off`):

```yaml
resourcePolicy:
  mode: apply                   # off (default) | dryRun | apply
  settling: 2h                  # 30m–48h after any change or member restart
  operatorHold: 24h             # 0–7d after an operator resource edit
  maxChangesPerWeek: 3          # 1–20, per component, all directions and dimensions
  components:                   # mirrors spec.components; absent = unmanaged
    engine:
      memory:
        floor: 2                # GiB; default: engine admission floor
        ceiling: 16             # mandatory
        thresholds: {scaleUpAt: 0.75, target: 0.70, scaleDownAt: 0.35}
        signals: {gcTimeFraction: 0.05}   # engine-declared secondary thresholds
        scaleUp:   {window: 30m, cooldown: 6h, maxStepFactor: 2}
        scaleDown: {enabled: false, window: 336h, cooldown: 336h, maxStepFactor: 0.85}
      cpu:
        ceiling: 4              # whole cores; moves maxCpu
      disk:
        ceiling: 500            # GiB; grow-only
        thresholds: {growAt: 0.75, urgentAt: 0.85, projectionHours: 72}
    extra:
      apm:
        replicas: {min: 1, max: 3}        # horizontal policy
        thresholds: {scaleUpAt: 0.75, target: 0.60, scaleDownAt: 0.30}
  urgentOutsideMaintenance: [disk]        # subset of disk, memory
```

OpenAPI: `ResourcePolicy` (`additionalProperties: false`), `ResourcePolicyComponents` with `engine`/`configServer`/`router`/`extra` keys, `ResourceDimensionPolicy {floor?, ceiling, thresholds?, signals?, scaleUp?, scaleDown?}`, `ReplicaPolicy {min, max, thresholds?, scaleUp?, scaleDown?}` and Go-duration strings validated server-side with the same parser as maintenance windows. `mode` defaults to `off`; every omitted field takes the engine default for that component and dimension.

- `mode: off` evaluates nothing. `dryRun` runs the full pipeline — signals, rules, gates, step calculation, capacity preflight and the server-side dry-run of the patch (ADR 0040) — and records the decision without writing the spec. `apply` additionally actuates it. Both are first-class: dry-run exists for rollout and threshold validation, not as a separate phase.
- A vertical dimension is managed only when it has a **mandatory ceiling**; a horizontal dimension only with `replicas.max`. `mode` other than `off` requires at least one managed dimension. Ceilings bound the resulting `maxRam`/`maxCpu`/`maxDisk`; floors bound the resulting `minRam`/`maxCpu` on scale-down and default to the engine's admission floor (for example 2 GiB for GR/PXC and Neo4j, 1.5 GiB for Kibana 9.x). Validation rejects floors below admission floors, `floor > ceiling`, disk dimensions on providers without `diskGrowth`, components the engine does not declare (ADR 0031) and `apply` without `spec.monitoring.enabled`.
- Cost is bounded **per component only**: ceilings and `replicas.max`. There is no installation-wide RAM, CPU or disk budget; operators who need one set ceilings accordingly. Installation-wide settings bound only concurrency (below).
- Values outside the policy are accepted on the resources themselves: the operator's explicit value wins (see below).
- Policy edits are classified as having no member effect and never trigger a rollout.

### Tunable thresholds

Every rule reduces each dimension to one **primary utilization** in 0–1 defined by the engine (for example Elasticsearch post-GC heap fraction, MySQL buffer-pool data-page fraction, WiredTiger cache fill, CPU seconds per `maxCpu` core, disk used fraction, per-replica CPU for horizontal policies) and optional **secondary signals** (GC time fraction, buffer-pool miss ratio, application-eviction rate, major-fault rate, I/O pressure). Engines publish, per component and dimension, the signal definitions, default thresholds, allowed ranges and whether the defaults are **campaign-validated**, in provider metadata (`GET /providers/{engine}`, next to component info). Thresholds, secondary signals, windows, cooldowns and step factors are tunable per cluster, per component and per dimension. Validation, applied on create/PUT/PATCH and their dry-run twins:

| Field | Range | Cross-field rule |
| --- | --- | --- |
| `scaleUpAt` (memory, CPU, replicas) | 0.50–0.95 | — |
| `target` | 0.30–0.90 | `target ≤ scaleUpAt − 0.05` |
| `scaleDownAt` | 0.05–0.70 | `scaleDownAt ≤ scaleUpAt − 0.20` (hysteresis margin) and `scaleDownAt ≤ target − 0.10` |
| `growAt` (disk) | 0.50–engine maximum | engine maximum is below the engine's own hard limit, for example 0.80 for Elasticsearch (85% low watermark) |
| `urgentAt` (disk) | `growAt + 0.05`–engine maximum | for example ≤ 0.84 for Elasticsearch |
| `projectionHours` | 12–168 | — |
| `signals.*` | engine-declared range per key | unknown keys rejected |
| `scaleUp.window` / `cooldown` | 10m–6h / 1h–7d | `cooldown ≥ window` |
| `scaleDown.window` / `cooldown` | 24h–30d / ≥ 24h | `window ≥ 2 × scaleUp.window`; engine minimums apply (14 days for Elasticsearch/MySQL memory) |
| `scaleUp.maxStepFactor` / `scaleDown.maxStepFactor` | 1.25–4 / 0.50–0.90 | engine maximum reduction applies (0.85 for Elasticsearch/MySQL memory) |
| `replicas.min` / `max` | component `MinReplicas`–`MaxReplicas` (≥ 1) | `min ≤ max`; provider `HorizontalScaling` required |

**Urgent triggers are not tunable off.** Cgroup OOM kills, Kibana heap exhaustion and disk at `urgentAt` always fire when their dimension is managed; `urgentAt` can move only inside its engine range. Tuning changes when a sustained decision happens, never whether an emergency is acted on. Urgent decisions still respect ceilings, step limits, budgets and gates.

**Default validation and operator tuning.** An engine's default thresholds for a dimension ship as campaign-validated only after dry-run campaign data (verification plan) supports them; with unvalidated defaults, `mode: apply` runs that dimension as `dryRun` and reports `DefaultsUnvalidated`. An operator who sets explicit `thresholds` for that dimension on a cluster takes ownership of them, and the dimension applies immediately on that cluster. Missing signals cannot be tuned around: a rule whose required series do not exist (marked as gaps below) stays `InsufficientData` whatever the thresholds.

### Which knob moves

The policy decides a **memory target** per component and translates it to bounds by derivation source, so the setting that matters actually changes:

- `minRam`-derived engines (Elasticsearch, Kibana, Logstash, MySQL/PXC, Neo4j, RabbitMQ): `minRam` = target; `maxRam` keeps its current gap above `minRam`, clamped to the ceiling and never below the target.
- MongoDB: `maxRam` = target (moves the cache); `minRam` is raised to at least `cache(target) + 1 GiB` so the guaranteed non-cache budget that `GoMemoryLimitBytes` computes stays positive.
- Weaviate: `maxRam` = target and `minRam` ≥ 0.85 × `maxRam`, since `GOMEMLIMIT` is not guaranteed memory on Zerops otherwise.
- Pinned components (`minRam == maxRam`) stay pinned.

CPU moves `maxCpu` (Zerops autoscales up to it; Weaviate derives `GOMAXPROCS` from it); `minCpu` only follows a floor. CPU mode is never changed automatically. Disk moves `maxDisk` together with `minDisk` where the provider requires `maxDisk ≥ minDisk`. A horizontal policy moves `replicas` only.

An explicit memory override in engine options (`innodb_buffer_pool_size`, Neo4j `heapMB`/`pageCacheMB`, PostgreSQL `shared_buffers`, RabbitMQ `vm_memory_high_watermark`/`total_memory_available_override_value`) disables the memory dimension for that component with reason `ExplicitMemoryOverride`: more RAM would not move the setting the signal measures.

### Evaluation

A control-plane evaluator runs every 5 minutes per cluster with `mode ≠ off`. It reads only data the control plane already collects — scraped samples (ADR 0014) and heartbeat-pushed observations (ADR 0070) — and issues **no platform reads**, so it adds nothing to the platform read budget. Only the capacity preflight of an actual decision reads the platform (below).

Because evaluation windows exceed the 24-hour sample retention, the evaluator persists compact rollups per member and signal: 5-minute buckets of min, mean, p95 and max, retained 30 days and pruned like metric samples. Bucket counts are bounded by policy-managed signals only (about twenty per member). It also persists, per component, a short **size history**: each size held, when, the peak workload served at it and whether a scale-up or urgent trigger occurred there.

Rules share one shape:

- **Sustained, not snapshot:** a scale-up condition must hold in ≥ 80% of buckets over `scaleUp.window`; a scale-down condition in ≥ 95% of buckets over `scaleDown.window` **and** its p99 below `scaleDownAt + 0.10`.
- **Coverage:** a window counts only when ≥ 90% of its buckets have fresh samples from every member of the component. Missing or stale data yields `InsufficientData`, never a decision; stale data is never zero (ADR 0014).
- **Worst member decides scale-up; every member must agree for scale-down.** The result applies uniformly to the component, which the spec already requires.
- **Settling:** samples within `settling` of any resource change or member restart (by any actor) are excluded. Cold caches and post-restart low heap would otherwise look like over-provisioning, and cold-cache misses like pressure. A scale-down window restarts after any member restart.
- **Hysteresis:** besides the validated `scaleDownAt` margin, a scale-down target must predict utilization at or below `target` at the new size.
- **Urgent triggers** bypass window and cooldown but not ceiling, step, budget or gates: an increase of the cgroup `oom_kill` or `max` event counter on two consecutive heartbeats within 10 minutes, Kibana heap exhaustion, or disk at `urgentAt`. They are allowed during settling: an OOM after a change shows the new size is still insufficient.

**Step size.** Proportional: `target size = current × observed / target`, rounded up to the platform granularity (0.25 GiB RAM, one core, 1 GiB disk, one replica), at least one granule, at most `current × scaleUp.maxStepFactor` (scale-down: at least `current × scaleDown.maxStepFactor`), then clamped to floor/ceiling and engine bounds (for example no RAM beyond what yields the 31744-MiB heap cap). A target equal to the current value at the ceiling records `AtCeiling` once and notifies.

**Disk.** Growth only, on the data volume (`karakoram_disk_used_bytes`/`karakoram_disk_total_bytes`, engine-specific where better). Grow when usage ≥ `growAt` (default 0.75), or when a linear 24-hour projection reaches 0.90 within `projectionHours` (default 72); urgent at `urgentAt` (default 0.85, engine maxima can be stricter). Grow to the larger of +25% and 30 days of projected growth, subject to step factor and ceiling. Disk is never scaled down.

### Conservative scale-down where cache benefit is invisible

Elasticsearch and MySQL memory scale-down is in scope for v0.6.0, with `scaleDown.enabled` still off by default. Their benefit from operating-system page cache (Lucene segments; binary and redo logs, and any non-`O_DIRECT` I/O) is invisible to heap and buffer-pool metrics, so a scale-down needs positive evidence that the smaller size is enough, not merely low internal occupancy:

- **All signals low:** primary utilization ≤ `scaleDownAt` (Elasticsearch post-GC heap; MySQL buffer-pool data pages / total pages with miss ratio ≤ 0.1%) **and** cgroup major-fault rate and I/O pressure low (`karakoram_cgroup_memory_major_faults_total`, `karakoram_cgroup_pressure_seconds_total{resource="io"}` "some" share ≤ 2%) **and** no read-latency regression: Elasticsearch query time per query (new `karakoram_elasticsearch_search_query_time_seconds_total`) and MySQL `Innodb_data_reads` rate within 10% of their 30-day median, with no thread-pool rejections. If the provider exposes no pressure or fault data (for example cgroup v1), scale-down is `InsufficientData`; it is never assumed safe.
- **Longer windows, smaller steps:** at least 14 days of window and cooldown, at most 15% reduction per step (`maxStepFactor ≥ 0.85`), one granule minimum.
- **Never below the last size stable under load.** A size is *stable under load* once the component held it for at least 7 days, served a workload peak (Elasticsearch indexing+search rate; MySQL `karakoram_mysql_questions_total` rate) of at least 80% of the 30-day peak, and saw no scale-up or urgent trigger. After a scale-down the component is on **probation** until the new size meets that test; no further scale-down happens on probation. A scale-up or urgent trigger during probation returns the component to the previous stable size (an ordinary gated decision) and records that size as a floor for 90 days. Without such history (for example after an operator edit), the current size is the stable size and scale-down proceeds one step at a time.
- Scale-down always waits for a maintenance window, never uses the urgent override, and counts against the weekly budget.

Other engines inherit the same shape when they gain scale-down rules; v0.6.0 enables scale-down only for the components marked in the scope table.

### Per-engine signals and rules

Shared prerequisite: generalize the Elasticsearch agent's cgroup reader into shared agent series `karakoram_cgroup_memory_events_total{event}` (`max`, `oom`, `oom_kill`), `karakoram_cgroup_memory_limit_bytes`, `karakoram_cgroup_memory_major_faults_total`, `karakoram_cgroup_pressure_seconds_total{resource,kind}` (PSI where cgroup v2 exposes it) and `karakoram_cgroup_cpu_throttled_seconds_total`, alongside existing `karakoram_process_resident_memory_bytes{process}`, `karakoram_process_cpu_seconds_total`, `karakoram_ram_used_bytes`/`karakoram_ram_total_bytes` and disk series. Container RAM usage alone is never a memory signal: on Zerops it includes page cache and grows by design.

**Elasticsearch data/master, Logstash, Kibana.**
Memory: post-GC heap occupancy, approximated by the per-bucket minimum of `karakoram_elasticsearch_jvm_heap_used_bytes / karakoram_elasticsearch_jvm_heap_max_bytes` ≥ `scaleUpAt` (0.75), or GC time (`karakoram_elasticsearch_gc_collection_seconds_total` rate) ≥ `signals.gcTimeFraction` (0.05) with heap floor ≥ 0.65. Gap: add old-generation post-collection usage, circuit-breaker trips and query time to the catalog; until then the bucket-minimum proxy is used. Logstash uses `karakoram_logstash_jvm_heap_used_bytes`; gap: heap max and GC series. Kibana has only `karakoram_kibana_up`/`karakoram_kibana_status_level`; it scales memory on heap-exhaustion observations (urgent) and node RSS ≥ 90% of the old-space cap; gap: event-loop delay and heap series. Knob: `minRam`. Scale-down: see the conservative rules above.
CPU: process CPU rate ≥ `scaleUpAt` of `maxCpu` with rejections > 0 or throttling.
Disk: relative to Elasticsearch watermarks via `karakoram_elasticsearch_fs_available_bytes`: grow at 0.75, urgent at 0.82, both below the 85% low watermark so allocation never stops. Dedicated masters, data nodes and each optional component are separate components with separate policies.

**MySQL Group Replication and PXC, single server.**
Memory: the buffer pool must be both **saturated** (free pages ≤ 1% of pool) **and missing** (`Innodb_buffer_pool_reads / Innodb_buffer_pool_read_requests` ≥ `signals.missRatio` (0.01) with read requests above an idle floor), or `Innodb_buffer_pool_wait_free` increasing. A hit ratio alone is meaningless on a pool that is not full. Gap: `internal/engine/mysql/myspec/metrics.go` exports connections, threads, questions and replication series only; v0.6.0 adds buffer-pool reads/requests/pages data/pages free/pages total/wait free and `Innodb_data_reads`. Urgent: mysqld RSS ≥ 95% of the limit or cgroup OOM. Knob: `minRam`; note the 768-MiB cap for clustered members ≤ 2 GiB, so the first useful clustered step is to 3 GiB. Scale-down: see the conservative rules above; never below 2 GiB for GR/PXC.
CPU: `karakoram_mysql_threads_running` p95 ≥ cores with process CPU ≥ `scaleUpAt` of `maxCpu`. Applier queue and replication lag (`karakoram_mysql_replication_applier_queue`, `karakoram_mysql_replication_lag_seconds`) are reported as context, not memory triggers.
Disk: data volume including binary logs; growth is blocked (one urgent step allowed, then `RequiresOperator`) when `karakoram_mysql_binlog_archive_lag_seconds` grows, because disk would mask failed archiving.

**ProxySQL (MySQL/PXC and PostgreSQL proxies): vertical only.**
CPU and memory move vertically from process CPU, RSS against the limit and cgroup OOM, with `karakoram_mysql_proxysql_connections_used`/`_free` (and PostgreSQL equivalents) as context. Replica count is never changed automatically: every ProxySQL instance opens its own backend pool and monitor connections to every database member, so adding instances multiplies backend connections against `max_connections` (200 by default) and monitor load; clients hold long-lived connections, so new instances do not relieve existing ones, while removing an instance disconnects its sessions. Count changes also carry ADR 0069's serving-preserving rules (exact live-fleet admission, maintenance-gated reductions, PostgreSQL pool-overlap budgeting), which are deliberate operator decisions. Vertical proxy changes use ADR 0069's resource path: serving-preserving on Zerops and Dokploy, whole-proxy stop/redeploy on Nomad, maintenance-gated everywhere.

**MongoDB replica sets and sharded clusters.**
Memory: WiredTiger cache saturation, `karakoram_cache_used_bytes / karakoram_cache_max_bytes` ≥ `scaleUpAt` (0.80, the eviction target) **and** application-thread eviction or pages read into cache above an idle floor. Gap: v0.6.0 adds dirty bytes, pages-read and application-eviction counters to `internal/agent/metrics.go`. Knob: `maxRam` with coupled `minRam` (above). Engine bounds apply to every shard; config servers and routers are separate components, routers scale CPU only.
CPU: process CPU ≥ `scaleUpAt` of `maxCpu`, with `karakoram_connections_current` as context.
Disk: shared disk series, plus oplog window (`karakoram_oplog_window_seconds`) as context.

**PostgreSQL and the Supabase core.**
No setting derives from RAM, and `karakoram_postgres_blocks_hit_total`/`blocks_read_total` count operating-system cache hits as reads, so a memory rule would act on noise; memory and CPU stay dry-run. Disk: `karakoram_postgres_database_size_bytes`, `karakoram_postgres_wal_size_bytes` and shared disk series; growth driven by WAL retention is blocked after one urgent step while `karakoram_postgres_slot_wal_unavailable`, archive backlog (`karakoram_postgres_archive_pending_segments`) or archiver failures indicate a fault.

**Neo4j.** Signals `neo4j_heap_used_bytes`/`neo4j_heap_max_bytes` exist (`internal/agent/neo4j/metrics.go:43`); page-cache hit ratio, faults and GC time are missing. The engine is a singleton, so every memory change is a full outage. Heap-only rules are available in dry-run, or in apply with operator-set thresholds.

**RabbitMQ.** `karakoram_rabbitmq_resident_memory_bytes`/`karakoram_rabbitmq_memory_limit_bytes` and `karakoram_rabbitmq_memory_alarm` are available, but memory pressure usually reflects backlog (`karakoram_rabbitmq_messages_ready`/`messages_unacked`) that more memory only postpones; the engine's own guidance is to reduce publisher pressure first. Raising `minRam` also raises the disk-free limit, which a rule must check against `karakoram_rabbitmq_disk_free_bytes`. Disk growth is in scope.

**Weaviate.** RSS against `GOMEMLIMIT`, `karakoram_weaviate_vector_index_capacity` and `karakoram_weaviate_lsm_bytes` are usable; Go heap/GC series are missing, and both memory and CPU changes restart members. Disk growth is in scope.

**OpenBao, Keycloak.** No derived setting; vertical memory/CPU out of scope. OpenBao disk growth is in scope.

### Horizontal policy for stateless components

A `replicas` policy changes a stateless component's desired replica count through the existing component lifecycle (`ReconcileStatelessComponent`, ADR 0031), never platform-native container autoscaling. Signals, per replica: process CPU against `maxCpu` (primary), plus component throughput or backlog where it exists. Scale-out when the mean per-replica utilization meets the sustained rule at `scaleUpAt` (default 0.75); add `ceil(n × observed / target) − n` replicas, at least one, at most doubling, clamped to `max`. Scale-in by **one replica at a time** when the per-replica utilization predicted for `n − 1` replicas stays at or below `target` and the scale-down rule holds over its window (default 24 hours, cooldown 24 hours).

Scale-in safety: every remaining replica must be Ready, the component must not be mid-rollout, and scale-in waits for a maintenance window (count reductions are already window-gated, ADR 0057). Removed instances receive the component's graceful termination (HTTP drain, Logstash pipeline shutdown flush); scale-in never removes an instance holding unreplicated state. Scale-out needs no window where the provider has `ReplicaScalePreservesServing` (all three providers), consistent with ADR 0069.

Per component:

| Component | Horizontal? | Signals | Reason |
| --- | --- | --- | --- |
| APM Server | Yes, v0.6.0 apply | CPU; `karakoram_apm_requests_total`, `karakoram_apm_events_accepted_total` | Stateless intake behind one service address; no queue survives an instance. |
| Logstash | Yes, v0.6.0 apply, **only with `persistentQueue: false`** | CPU; `karakoram_logstash_events_in_total`/`events_out_total` lag; gap: worker utilization and queue size | A persistent queue lives on each container's runtime disk and is lost on removal ([stack](../elasticsearch/stack.md)); scale-in would discard queued events. With a persistent queue the component is vertical only. Pull-based inputs must tolerate multiple consumers; that is the operator's pipeline contract. |
| Kibana | Yes, dry-run | CPU; gap: request rate, latency, event-loop delay | Stateless (state in Elasticsearch), but without request signals CPU alone does not distinguish report rendering from UI load. |
| Supabase `rest`, `auth`, `storage`, `imgproxy`, `functions`, `gateway` | Yes, v0.6.0 apply | CPU; gap: gateway request rate and latency | Stateless HTTP services over the PostgreSQL core and object storage. Connection budgets toward PostgreSQL are checked in the patch dry-run. |
| Supabase `realtime` | Yes, dry-run | CPU (primary); gap: concurrent connections per node and channel join rate | Since v0.5.1 every enabled Realtime instance joins one Erlang cluster over mutually authenticated TLS, sharing tenants, broadcast and presence across nodes ([Realtime cluster](../supabase/components.md#realtime-cluster), `internal/agent/supabase/render.go`). Scale-out is cheap: a new node joins through discovery without restarting existing members. Scale-in is not lossless, which keeps it out of horizontal apply: removing a node closes its websockets and drops its clients' presence until they rejoin, and Postgres Changes committed while clients resubscribe are not replayed. Scale-in therefore removes one node at a time, with an engine minimum scale-down window and cooldown of 7 days, and only inside a maintenance window. Connection and join-rate series are not yet exported by the agent, and CPU alone does not distinguish many idle sockets from broadcast fan-out, so defaults stay dry-run; an operator who sets explicit thresholds may apply. A `maxCpu` change rolls every instance and closes its sockets, so vertical CPU is dry-run too. Per-node rate limits and join budgets multiply with N, so scaling out also raises the effective per-tenant limits. |
| Supabase `pooler`, `studio`, `meta`, `analytics`, `vector` | No | — | The pooler multiplies database connections like ProxySQL; the others are administrative, singleton-by-design or per-node collectors. |
| Temporal `frontend`, `matching`, `history`, `worker` | Yes, dry-run | CPU; gap: gRPC request rate/latency, task backlog | Stateless roles, but history scale changes move shard ownership and cause latency spikes; apply needs Temporal series to tell useful from harmful changes. |
| Keycloak | No | — | Single-instance qualification only (`MaxReplicas: 1`); multi-instance cache discovery is not supported. |
| Data MCP companion | No | — | Legacy initialize-based MCP sessions are per instance; the companion is a singleton. |
| ProxySQL | No (vertical only) | — | See above. |

**One dimension at a time.** A component with both vertical and horizontal policies changes only one dimension per operation, and cooldown and settling apply to the component across dimensions. Memory pressure (heap, OOM) is always vertical, because more replicas do not enlarge a heap. CPU or throughput pressure scales out first and moves `maxCpu` only once replicas are at `max`. Scale-in happens only when no vertical decision is pending.

### Capacity preflight

Before writing a scale-up or scale-out generation, the control plane runs an optional provider preflight, `infra.ResourcePreflight.PreflightResources(ctx, service, current, target)`, returning `Fits`, `DoesNotFit(reason)` or `Unknown`. It uses fresh platform reads (never steady-observation snapshots, ADR 0070); it runs only for actual decisions, so its read cost is bounded by the weekly change budget. `DoesNotFit` records `Blocked/CapacityUnavailable` with the reason and writes nothing. `Unknown` proceeds to the patch dry-run and platform submission; a platform rejection then becomes `Blocked/PlatformRejected` with Zerops' bounded diagnostic (`internal/infra/zerops/errors.go:205-227`), never a retry loop.

- **Zerops.** The public REST API ([reference](https://docs.zerops.io/references/api) and its OpenAPI document) exposes no organization or project compute quota and no remaining-capacity endpoint. The related fields are a project `maxCreditLimit` (the daily spending limit, which per [pricing](https://docs.zerops.io/billing/pricing) sends a warning but does not stop services, so it is not a capacity signal), client billing status `GET /billing/client/{id}/status` (credit only, requiring a client role with `canViewFinances`, which Karakoram's project-scoped token does not have), and `objectStorageDiskGBytesMax` in client settings (object storage only). [Zerops scaling](https://docs.zerops.io/features/scaling) documents static limits (up to 10 containers per service; maximum scaling steps of 32 GB RAM and 128 GB disk). The permanent Zerops design is therefore: the preflight checks those static limits and returns `Unknown` otherwise, the patch dry-run validates the change, and a platform rejection records `Blocked/PlatformRejected` with its diagnostic. This is not a stopgap awaiting a capacity API.
- **Nomad.** Reuse the capacity-aware placement logic (`internal/infra/nomad/capacity.go:76-93`): the pinned node's `NodeResources` minus `ReservedResources` minus other allocations, plus the member's current allocation, must cover the new `MemoryMB` and CPU, followed by a Nomad scheduler plan of the pinned task. Failure returns `DoesNotFit` with the same message as placement (`capacity.go:202`).
- **Dokploy.** `cluster.getNodes` (already read, `internal/infra/dokploy/backend.go:46`) returns Docker node descriptions with total `NanoCPUs`/`MemoryBytes`. Subtract reservations of Karakoram-owned applications on the pinned node; reservations of other services are not reliably visible, so a pass is `Unknown`-grade evidence and only a clear shortfall returns `DoesNotFit`. A Swarm task left pending for lack of resources is detected by the convergence timeout and blocks the component.

### Actuation through reconciliation

An apply decision becomes a durable `autoscale-resources` operation (ADR 0004) carrying the decision ID, component, dimension, before/after values and the generation it was evaluated against:

1. **Admission gates**, re-checked at claim: cluster `Ready` and not degraded; applied generation equals desired generation; every member healthy and every voting member present (full redundancy, not merely quorum); no other pending or running operation (except as below) and no `PlatformCooldown`; not deleting, suspended, restoring, upgrading or a managed drill target (ADR 0058); installation concurrency available.
2. **Capacity preflight** (above), for increases.
3. **Patch construction and dry-run.** Build the resource merge patch and run it through the server-side dry-run path (ADR 0040): normalization, defaults, engine validation, provider capabilities and admission. Any classified effect other than a resource or replica change, or any validation failure, records `Blocked` with the reason; nothing is written.
4. **Conditional write.** Store the patch as a new generation only if the desired generation still equals the evaluated one. `RequestedBy` is the autonomous actor `autoscaler` with the decision ID, extending the actor list of [ADR 0013](0013-auth-casbin-rbac.md); audit and events show who and why. A concurrent operator change wins and the operation ends `Superseded`.
5. **Normal convergence.** `Sync` applies the generation exactly as an operator patch: per-member rolling resource changes or component scaling, the engine's restart/readiness/quorum gates, maintenance-window gating (ADR 0057). The operation waits for applied generation and `Ready`, then for `settling`, then succeeds. Urgent decisions whose dimension is listed in `urgentOutsideMaintenance` set the server-managed maintenance override for that generation only; memory is excluded by default because restarts are the cost being avoided.

At most one autoscale operation per cluster exists at a time, and the evaluator proposes nothing while one is open. Disk and memory decisions for the same component in one evaluation are combined into one patch, so one rolling pass applies both; horizontal decisions are never combined with vertical ones.

**Urgent disk growth during a backup.** The "no other running operation" gate has one exception: an urgent disk decision may run while a backup operation is in progress when the provider and engine grow the volume **without restarting or stopping any member**. A provider qualifies with `diskGrowth`: only Zerops, where Zerops has confirmed that Local Storage volume growth does not touch the attached runtime; Nomad and Dokploy have no growth. Platform confirmation does not cover the engine's side: an engine qualifies only by declaring `VolumeGrowthPreservesServing`, proven by an engine contract test, when it grows the owned volume as a separate step outside the member rolling path. In v0.6.0 this is PostgreSQL and the Supabase core, whose owned-volume growth already runs before database health and maintenance gates as a separate `resize-volume` step ([PostgreSQL operations](../postgres/operations.md), `internal/engine/postgres/sync.go:1130-1141`). Elasticsearch, which also submits a separate volume `disk` action (`internal/engine/elastic/sync.go:154-158`), qualifies once its contract test shows no member restart. All other engines route disk changes through their rolling member path and wait for the backup to finish. Restore, upgrade and the other excluded operations are never overlapped.

**Failure.** If the generation fails (deployment retries exhausted, readiness timeout, platform rejection), the operation fails and the component becomes `Blocked/ChangeFailed`. If the engine's checkpoint shows that no member applied the new resources, the autoscaler writes one attributed revert generation; otherwise it leaves desired state alone and relies on the engine's recovery path. A blocked component stays blocked until `POST /clusters/{cluster}/resource-policy/resume` or an operator resource edit.

### Operator edits and attribution

Operators always win. A resource or replica edit by any non-`autoscaler` actor re-baselines that component: its rollups restart from the edit, its size history marks the new size as the current stable size, an open autoscale operation that has not written its generation is cancelled, and only urgent triggers act during `operatorHold`. A value outside the policy bounds is kept; the component reports `OutsideBounds` and the evaluator does not move it until bounds or the value change. Lowering a ceiling below the current value does not shrink anything; it reports `AboveCeiling`.

### API, MCP and RBAC

- `spec.resourcePolicy` through cluster create/PUT/PATCH and their dry-run twins, authorized by `clusters:update`. Changing `mode` to `apply` is a classified dry-run effect (`autoscaling-enabled`); MCP requires `confirm` for it because it authorizes future restarts. That is the only human confirmation: once apply mode is on, the first and every later decision is applied without per-decision approval. Other policy edits, including thresholds, are ordinary `write` tools.
- `GET /clusters/{cluster}/resource-decisions` (cursor-paginated) and `GET …/resource-decisions/{id}`, `clusters:read`: decision ID, mode, trigger (`sustained`/`urgent`), rule, threshold source (`default`/`cluster`), evidence (signal, window, coverage, observed values), preflight verdict, before/after, outcome (`recorded`, `applied`, `blocked`, `superseded`, `failed`) and operation ID. Retain the last 200 per cluster.
- `POST /clusters/{cluster}/resource-decisions/{id}/apply`, `clusters:update`, applies a recorded `dryRun` decision as the same operation, attributed to the caller; refused if the evaluated generation changed. MCP: `risk: write`, `confirm: none`, like an ordinary resource patch.
- `POST /clusters/{cluster}/resource-policy/resume`, `clusters:update`.
- Installation setting `GET/PUT /settings/resource-autoscaling`, `settings:read/update`: `enabled` (default true; false is the **global kill switch** and makes every effective mode `off`) and `maxConcurrentClusters` (1–10, default 2). `KARAKORAM_RESOURCE_AUTOSCALING=off` forces the switch off at startup regardless of stored settings, for recovery when the API is unavailable. The per-cluster kill switch is `mode: off`. Neither cancels a generation already written; it stops new decisions and abandons unwritten ones.
- Status: `status.resourcePolicy` reports effective mode, per component and dimension a state (`Idle`, `InsufficientData`, `DefaultsUnvalidated`, `Pending`, `Applying`, `Settling`, `Probation`, `Cooldown`, `OperatorHold`, `AtCeiling`, `OutsideBounds`, `AboveCeiling`, `Blocked`), effective thresholds and their source, the next eligible time, the remaining weekly budget and the last decision. Condition `ResourcePolicy` is informational and never makes a cluster unready, like `AgentsCurrent`.
- Events: `ResourceScaleRecommended` (dry-run), `ResourceScaleApplying`, `ResourceScaled`, `ResourceScaleBlocked`, `ResourceCeilingReached`, deduplicated per component, dimension and target.
- Notifications (ADR 0058): new categories `resource-scaled` (info), `resource-scaling-blocked` and `resource-ceiling-reached` (warning); failed operations also use `operation-failed`.
- Metrics: `karakoram_resource_policy_mode`, `karakoram_resource_decisions_total{component,dimension,direction,outcome}`, `karakoram_resource_policy_blocked{component,dimension}` and `karakoram_resource_policy_at_ceiling{component,dimension}`.

### Safety model

- **Restart cost is the default assumption.** Any memory, CPU or disk change goes through the engine's per-member disruption path; no change is assumed non-disruptive. Cold caches after restart, primary step-downs and failovers are the accepted price, bounded by cooldown and `maxChangesPerWeek`.
- **Feedback loops** are cut by settling exclusion, restart-reset scale-down windows, the validated hysteresis margin, probation and the separately enabled, slower scale-down.
- **Budgets:** per component `maxChangesPerWeek` counts every direction and dimension, including urgent changes; exhaustion sets `Blocked/BudgetExhausted` and notifies. Ceilings and `replicas.max` are the cost bound; there is deliberately no installation-wide resource budget. Installation concurrency bounds simultaneous rollouts.
- **Never during** degraded state, missing members, restore, upgrade or agent rollout, replacement, credential/certificate rotation, PITR re-anchoring, deletion or suspension. Backups delay every decision except qualifying urgent disk growth.
- **Multi-member uniformity:** components are scaled as a whole; there is no per-member size.
- **Singletons:** a single-member stateful component (Neo4j, single-server MySQL, single-node Elasticsearch or MongoDB) restarts with an outage. `apply` for such a component requires at least one maintenance window; only disk may be urgent outside it.
- **Zerops in-range autoscaling** keeps operating between the bounds the policy sets; the policy moves bounds, never fights in-range scaling, and preserves the remaining autoscaling configuration (`minFreeResource`, swap, start CPU). Container counts stay pinned to `replicas`.
- **Platform rejections and capacity** fail at preflight, dry-run or convergence and block the component; they are never retried in a loop.
- **Audit trail:** each change is a generation with `RequestedBy: autoscaler`, an operation, events and a retained decision with evidence and threshold source.

### Provider differences

| | Zerops | Nomad | Dokploy |
| --- | --- | --- | --- |
| Memory/CPU apply | Moves autoscaling bounds; in-range scaling continues | `MemoryMB` = `maxRam`, a hard limit; job re-registration replaces the allocation on its volume's node | Reservation `minRam`, limit `maxRam`; `ForceUpdate` replaces the task on its volume's node |
| Capacity preflight | Static documented limits only; otherwise `Unknown` | Node allocatable minus reservations and allocations, plus scheduler plan | Node totals minus Karakoram-owned reservations; advisory |
| Capacity failure | Mutation rejected; `PlatformRejected` | `DoesNotFit` before disruption | Pending task; convergence timeout |
| Disk | Grow-only `maxDisk`; urgent growth may overlap a backup for qualifying engines | Not supported (no `diskGrowth`) | Not supported (no `diskGrowth`) |
| Horizontal | Container count = `replicas` | Job count = `replicas` | Swarm replicas = `replicas` |
| OOM signal | cgroup events inside the runtime | Hard limit makes OOM kills the primary memory signal | Same as Nomad |

On Nomad and Dokploy the policy is the only vertical scaling. Because stateful tasks are pinned to the volume's node, scale-up is limited by that node's free capacity; `Blocked/CapacityUnavailable` is expected and reported, never resolved by relocation.

### v0.6.0 scope

| Engine / component | Memory | CPU | Disk | Horizontal | Scale-down |
| --- | --- | --- | --- | --- | --- |
| Elasticsearch data/master | Apply | Apply | Apply | — | Memory (conservative) |
| Logstash | Apply | Apply | — (ephemeral) | Apply without persistent queue | Replicas |
| Kibana | Apply (urgent + RSS) | Apply | — | Dry-run | — |
| APM | — | Apply | — | Apply | Replicas |
| MySQL GR / PXC / single | Apply | Apply | Apply | — | Memory (conservative) |
| ProxySQL (MySQL, PostgreSQL) | Apply on Zerops/Dokploy, dry-run on Nomad | Same | — | Never | — |
| MongoDB data, config servers | Apply | Apply | Apply | — | — |
| MongoDB routers | — | Apply | — | — (operator-owned) | — |
| PostgreSQL / Supabase core | Dry-run | Dry-run | Apply | — | — |
| Supabase `rest`, `auth`, `storage`, `imgproxy`, `functions`, `gateway` | — | Apply | — | Apply | Replicas |
| Supabase `realtime` | — | Dry-run | — | Dry-run | — |
| Neo4j, RabbitMQ, Weaviate | Dry-run | Dry-run | Apply | — | — |
| Temporal roles | — | Dry-run | — | Dry-run | — |
| OpenBao | — | — | Apply | — | — |
| Keycloak, Data MCP companion, other Supabase services | — | — | — | — | — |

"Apply" means apply-capable; it still requires campaign-validated defaults or operator-set thresholds. "Dry-run" dimensions may be applied on a cluster whose operator sets explicit thresholds, provided their required signals exist. Vertical memory/CPU apply targets Elasticsearch, Logstash, Kibana, MySQL/PXC and MongoDB because each has a deterministic RAM-to-setting derivation, a rolling path with native gates for multi-member topologies, and signals that are present or close with small, testable catalog additions. Horizontal apply targets components that are stateless behind one service address and whose scale-in loses nothing.

## Consequences

Clusters with `apply` stop running into fixed heaps, saturated caches, overloaded stateless services and full disks without an operator, at the cost of unattended rolling restarts and replica changes. Each restart costs cold caches and, for primaries, a step-down; singleton components incur an outage, confined to maintenance windows. Costs are bounded per component by ceilings, replica maxima, cooldowns and weekly budgets, and every change is attributable and reversible by an operator edit. Without an installation-wide budget, the sum of ceilings is the operator's worst case.

Per-cluster tuning lets operators apply immediately with thresholds they own, so a bad tuned threshold is the operator's restart budget to spend; validation rejects only unsafe or contradictory values, not merely poor ones. Default thresholds remain dry-run until campaign data validates them.

The control plane gains a durable rollup table and size history, decision records, an operation kind, three notification categories, a provider preflight interface, an engine growth capability and agent metric additions for MySQL, MongoDB, Elasticsearch and cgroups. Evaluation adds no platform reads; preflight reads only per actual decision. Control-plane downtime pauses evaluation; databases keep running at their last size.

Failure modes accepted:

- Proxy rules can be wrong: a heap floor that is high because of a large but healthy cache, or a miss ratio driven by a one-off scan. Windows, coverage and budgets limit the damage to a bounded number of restarts and a ceiling of cost; they do not make rules correct.
- Scale-down can remove headroom a rare peak needed. It is off by default, slow, waits for a maintenance window, and returns to the last stable size on the first sign of pressure during probation.
- Uniform scaling over-provisions skewed members (for example a hot shard).
- On Zerops a capacity shortfall is always learned from a rejected mutation, after dry-run, because the platform offers no capacity query; on Dokploy the preflight cannot see other tenants' reservations.
- Urgent disk growth during a backup relies on the engine's growth step being non-disruptive. The platform side is confirmed by Zerops; the engine side rests on contract tests.
- Horizontal scaling assumes stateless instances behind one address; Logstash pull inputs and Supabase services must tolerate extra instances, and scale-in drops in-flight requests that exceed the drain period.
- A conditional write can lose to an operator edit that arrives later and is less informed; the operator still wins.
- Revert after failure happens only when no member changed; otherwise the cluster may stay on a mixed or new size until the engine's recovery path finishes.
- On Nomad and Dokploy a node without spare memory blocks scale-up permanently until capacity changes.

### Verification plan

- **Unit:** table-driven rule evaluation over synthetic rollups for coverage, settling exclusion, restart-reset windows, hysteresis, urgent confirmation, step rounding, ceiling/floor and engine caps, probation and stable-size tracking, one-dimension-at-a-time ordering, operator re-baselining, conditional-write conflicts, budgets and both kill switches; translation from memory target to bounds for every engine and pinned/ranged components; threshold validation for every range and cross-field rule; policy validation and OpenAPI round-trips.
- **Provider:** preflight verdicts for Nomad (fits, does not fit, plan failure), Dokploy (clear shortfall, advisory pass) and Zerops (static limits, `Unknown`), and rejection classification.
- **Engine contract:** extend `internal/engine/enginetest` so an autoscaler-generated resource or replica generation produces exactly the behavior of an operator patch (deployment resources, rolling order, maintenance gating), gates refuse during each excluded operation kind, and `VolumeGrowthPreservesServing` engines grow the volume without stopping a member during a backup.
- **Agent/native:** cgroup event, major-fault, PSI and throttling parsing; InnoDB buffer-pool, WiredTiger eviction, JVM heap and query-time series against real processes, including counter resets.
- **Replay:** recorded metric traces from load tests run through the evaluator in `dryRun`, asserting no oscillation, at most one change per cooldown and correct probation reverts.
- **Live campaign** on Zerops for each apply-capable engine and component, plus Nomad and Dokploy for memory/CPU and replicas: drive heap, buffer-pool, cache, CPU and disk pressure to trigger one step; verify rolling with readiness and quorum gates; hold steady low load for 48 hours after the change without scale-down; exercise Elasticsearch and MySQL scale-down inside a window and a probation revert under renewed load; scale APM, Logstash and Supabase services out and in under traffic and count failed requests; force an OOM to exercise the urgent path; fill a PostgreSQL disk during a running backup and verify that no member restarts (a verification of the platform-confirmed and contract-tested behavior, not a precondition for the exception); flip the global and per-cluster kill switches mid-decision; edit resources mid-rollout; set a ceiling above the platform's limit and exhaust Nomad node memory to exercise rejection and preflight. Default thresholds are marked campaign-validated per engine and dimension only once false-positive and false-negative rates are recorded in `dryRun` on these runs; until then they stay dry-run unless an operator sets thresholds.

## Alternatives considered

- **Rely on Zerops autoscaling alone:** works for run-time allocations but cannot move settings fixed at start from the spec, and does not exist on Nomad or Dokploy.
- **Recommend only:** keeps humans in the loop but leaves the incident to whoever is awake. Dry-run remains a mode for validation and cautious clusters; apply is the goal.
- **Human approval of the first applied change:** adds a step that delays the first, often most urgent, decision; the explicit confirmation when enabling apply mode, plus dry-run, already gives the operator that review.
- **Fixed, untunable thresholds:** simpler to validate, but blocks operators who know their workload from applying before campaign data exists, and fits no workload exactly.
- **Platform-native horizontal autoscaling (Zerops minimum/maximum containers):** Zerops adds containers only after vertical scaling reaches its maximum and knows nothing of engine configuration publication or readiness; Nomad and Dokploy have no equivalent.
- **Horizontal scaling of stateful members or ProxySQL:** adding replicas does not enlarge a member's heap or cache, changes quorum and data distribution, and for ProxySQL multiplies backend connections; these stay operator decisions.
- **Live per-process heap resizing from the allocation:** JVM heap and InnoDB pool sizing would chase a moving allocation, mixing restarts into ordinary platform behavior; heap and WiredTiger cache cannot be resized safely in place for every engine; and the allocation is not guaranteed memory.
- **External autoscaler over the API:** possible today with `/metrics` and PATCH, but it lacks gate awareness, settling, attribution and conditional writes; every operator would rebuild them. The API remains open to such tools; the policy can be left `off`.
- **Installation-wide resource budget:** duplicates per-component ceilings and introduces cross-cluster contention for a shared allowance; ceilings are explicit where the cost is incurred.
- **Scale members individually:** fits skewed load, but the spec is per component, and mixed sizes complicate failover and capacity reasoning.
- **Automatic revert after any failure:** a revert is another rolling restart on an already struggling cluster; only the no-member-changed case is reverted.
