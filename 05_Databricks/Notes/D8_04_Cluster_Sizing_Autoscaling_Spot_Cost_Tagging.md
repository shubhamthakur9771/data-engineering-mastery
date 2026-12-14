# D8 — Part 4 of 5: Cluster Sizing, Autoscaling, Spot vs On-Demand, DBU Cost & Tagging

---

## 9. Cluster Sizing & Autoscaling Strategy `[PROF]` (heavily weighted)

### 9.1 What it is
Choosing (a) **cluster mode** (all-purpose vs. job vs. SQL warehouse vs. serverless), (b) **node type** (driver + worker VM SKUs — general purpose, memory-optimized, compute-optimized, storage-optimized/delta-cache-optimized), (c) **fixed size vs. autoscaling min/max workers**, and (d) **DBR (Databricks Runtime) version + Photon toggle** — the full set of levers that determine both performance and cost for a given workload.

### 9.2 Why it matters
This is THE central cost/performance trade-off topic on the Professional exam: right-sizing is the difference between wasted spend (over-provisioned, idle capacity) and slow/failed jobs (under-provisioned, spill/skew/timeout). There's no single "correct" cluster size — it's a workload-shape-dependent decision, and the exam tests *reasoning*, not memorized numbers.

### 9.3 Cluster Types — decision framework

| Cluster Type | Use When | Cost Characteristic |
|---|---|---|
| **All-purpose (interactive)** | Shared, ad-hoc development/exploration by multiple users/notebooks attached simultaneously | Runs continuously (until auto-termination); more expensive per hour of *idle* time if left running — always set an **auto-termination** timeout. |
| **Job cluster** | Production scheduled/triggered Workflows — cluster is created fresh for the job run and terminated immediately after | Cheaper (lower DBU rate than all-purpose in most Databricks pricing tiers) and eliminates idle cost since it never sits idle between runs — **default recommendation for production pipelines**. |
| **SQL Warehouse (classic/pro/serverless)** | BI/SQL workloads, dashboards, ad-hoc analyst queries | Auto-suspends after inactivity; serverless variants start near-instantly (no cold cluster-boot wait) at a cost premium. |
| **Serverless compute (notebooks/jobs)** | Fast-start, zero-cluster-management workloads (this is what Free Edition uses) | Pay-per-use with rapid start/stop; abstracts away node type/autoscale config entirely — trades tuning control for operational simplicity. |

### 9.4 Node Type Selection

| Workload Shape | Recommended Node Family | Why |
|---|---|---|
| Heavy shuffles/aggregations, generally CPU-bound transforms | **Compute-optimized** (high vCPU:memory ratio) | More cores per $ for CPU-bound work. |
| Large joins/caching, wide aggregations that spill easily | **Memory-optimized** (high memory:vCPU ratio) | Reduces spill (Part 3 §7.2) by giving more execution memory per core. |
| ML training / Photon-heavy analytical SQL | **General purpose** or GPU-enabled (for ML) | Balanced default; GPU only for actual ML training workloads, not standard ETL. |
| Heavy Delta Lake I/O with repeated reads of the same data | Node types with **local NVMe for Delta Cache** (disk cache of remote Parquet/Delta files) | Delta Cache accelerates repeated reads dramatically — relevant when the same tables are scanned across many notebook cells/queries in a session. |

### 9.5 Autoscaling — What/Why/Edge Cases
- **What**: instead of a fixed worker count, you set `min_workers`/`max_workers`; Databricks adds/removes workers based on pending task backlog.
- **Why**: handles variable/unpredictable workloads (e.g., a job whose input data volume varies day to day) without manual resizing, and avoids paying for peak-sized capacity 100% of the time.
- **Edge cases**:
  1. **Autoscaling lag**: scale-up isn't instantaneous (new nodes take time to provision and join) — for **latency-sensitive** short jobs, autoscaling overhead can make a **fixed, right-sized cluster** faster and simpler than autoscaling's ramp-up delay; autoscaling shines for **long-running, variable-load** jobs, not short bursty ones.
  2. **Autoscaling doesn't fix skew**: adding more workers doesn't help if one task/partition is a bottleneck — skew is an algorithmic problem (Part 3 §7.1), not a capacity problem; a classic exam trap is "just enable autoscaling" as a wrong answer to a skew symptom.
  3. **Min workers set too low** causes repeated scale-up/down thrashing on spiky-but-frequent workloads — sometimes a slightly higher `min_workers` is cheaper *and* faster than aggressive scale-down due to avoided re-provisioning churn.
  4. **Streaming/continuous jobs**: autoscaling behaves differently for Structured Streaming — scale-down is conservative to avoid disrupting stateful stream processing (don't expect the same responsiveness as batch autoscaling).

### 9.6 Where else
- Directly maps to **ADF's Azure Integration Runtime (Auto-Resolve) scaling** and **Azure Synapse Spark pool autoscale (min/max nodes)** if you've configured those — same min/max-node mental model.
- Node-type selection maps to **choosing an Azure VM SKU family** (Dv5 general purpose vs. Ev5 memory-optimized vs. Fv2 compute-optimized) — Databricks node types are literally built on these same underlying cloud VM SKUs.

### 9.7 Free Edition / Local
- **Free Edition**: uses **serverless compute exclusively** — no manual node-type/autoscale-range configuration exists (it's abstracted). This entire cluster-sizing decision framework is a **classic-cluster, paid-tier concept** — practice it **theoretically**: reason through "given workload X (CPU-bound vs memory-bound vs I/O-bound), which node family and min/max range would you pick, and why" using the tables above, since Free Edition won't let you click through the actual cluster-creation UI with these options.
- **Locally**: `local[*]` mode uses all your machine's cores as a fixed "cluster" — no autoscaling concept applies (you have one fixed box); practice the *conceptual* sizing trade-offs by varying `local[N]` core counts and observing Spark UI parallelism/performance differences for a fixed workload, e.g.:
  ```python
  spark = SparkSession.builder.master("local[4]").getOrCreate()   # vs local[2], local[8]
  ```

---

## 10. Spot vs. On-Demand Instance Mix `[PROF]`

### 10.1 What it is
**Spot instances** (Azure Spot VMs / AWS Spot Instances / GCP Preemptible VMs) are spare cloud capacity offered at a steep discount (often 60–90% cheaper than on-demand) but can be **reclaimed by the cloud provider with short notice** at any time. Databricks clusters can mix **on-demand** (guaranteed, full price) and **spot** instances, typically via a **"first N on-demand, rest spot"** policy — commonly the driver stays on-demand (it holds critical state) while workers are a spot/on-demand mix.

### 10.2 Why it matters
Spot instances are one of the single biggest cost levers available (a large discount on the compute-hour cost, independent of DBUs, since DBU is Databricks' software-usage fee while instance cost is the separate underlying cloud infra fee) — but introduce **fault-tolerance requirements**: a reclaimed spot worker mid-job causes task failures that Spark must recover from by recomputing lost partitions.

### 10.3 Best-practice pattern
- **Driver: always on-demand** — losing the driver kills the whole job; there's no recovering from that, so never risk it on spot.
- **Workers: spot for fault-tolerant, restartable batch ETL**; use **on-demand** for latency-sensitive, SLA-critical, or non-idempotent-if-interrupted workloads.
- Combine with **autoscaling**: set a spot/on-demand mix where the "floor" (`min_workers`) is on-demand for baseline reliability, and the "burst" capacity (`max_workers` beyond the floor) is spot for cost-efficient scale-out.
- Databricks (and the underlying cloud) supports **"spot with on-demand fallback"**: if spot capacity isn't available/gets reclaimed repeatedly, the cluster automatically falls back to on-demand for the affected nodes to keep the job progressing (a resiliency setting worth knowing exists, exam-relevant as "how do you make a spot cluster still reliable").

### 10.4 Where else
Directly parallel to **Azure Spot VMs** used in AKS node pools or Azure Batch, and to ADF's underlying compute choices when using Synapse Spark pools with spot nodes — same discount-vs-reclamation trade-off pattern across the Azure ecosystem.

### 10.5 Free Edition / Local
This is a **classic-cluster, paid-tier, cloud-infrastructure-billing concept** — Free Edition's serverless model doesn't expose spot/on-demand choice at all (Databricks manages that abstraction internally, if at all, for serverless). **Explain and reason theoretically**: no local equivalent exists either (your laptop can't be "reclaimed" by a cloud provider) — understand this purely as a cost-engineering concept for the exam and for real paid deployments.

### 10.6 Edge Cases
1. **Job fails outright on spot reclamation instead of gracefully retrying**: usually means task-level retries (Spark's own `spark.task.maxFailures`, default 4) or job-level retries weren't sufficient, or the reclamation took out the driver (misconfigured driver-on-spot) — always put the driver on-demand.
2. **Frequent spot reclamation in a specific region/VM-family/time-of-day**: spot availability is genuinely variable; a resilient production design uses **spot fallback to on-demand** (§10.3) rather than assuming spot is always available — treat spot capacity as "best-effort," never "guaranteed."
3. **Non-idempotent write logic + spot interruption** = **partial/duplicate writes** if a task is killed mid-write and retried without idempotent semantics (`MERGE`, `INSERT OVERWRITE` with proper partitioning, or Delta's transactional guarantees) — this compounds with the Part 2 §3.7 point about job retries; spot instances make idempotency even more critical, not optional.
4. **Cost isn't automatically lower just by "using spot"**: if reclamation-driven retries balloon runtime enough, the wall-clock-time cost of DBUs (which you still pay for compute-hours, retried or not) plus reduced throughput can offset the per-instance-hour discount — profile actual end-to-end cost, not just the sticker discount rate.

---

## 11. DBU Cost Awareness & Tagging for Cost Attribution `[PROF]`

### 11.1 What is a DBU
A **Databricks Unit (DBU)** is a unit of processing capability, billed per second/hour of use, **separate from the underlying cloud infrastructure cost** (VM compute, storage, networking billed directly by the cloud provider). Your total Databricks bill = (DBUs × DBU rate, which varies by **workload type**: Jobs Compute, All-Purpose Compute, SQL Compute/Serverless, DLT, etc.) + (cloud infra cost for the VMs/storage/network).

### 11.2 Why it matters — DBU rate varies by compute type
This is a core exam cost-reasoning point:
| Compute Type | Relative DBU Rate | Why |
|---|---|---|
| All-Purpose Compute (interactive clusters) | Highest | Supports live, shared, multi-user interactive use. |
| Jobs Compute (automated job clusters) | Lower than All-Purpose | No interactive overhead; used for production automation — **prefer job clusters over all-purpose clusters for scheduled production pipelines** purely on this rate difference alone. |
| SQL Compute (Warehouses) | Rate varies by warehouse size/serverless | Purpose-built for BI/SQL concurrency. |
| Serverless (Jobs/Notebooks) | Convenience premium | Pay for instant-start + zero-ops, typically at a rate premium vs. self-managed classic clusters, but can be cheaper overall if it eliminates idle-cluster waste. |
| Photon-enabled (any of the above) | Higher DBU rate per hour | Offset by (often) large runtime reduction — net cost can still be lower (see Part 3 §8.2). |

### 11.3 Practical cost-optimization levers (summarize the whole module)
1. Use **job clusters**, not all-purpose clusters, for scheduled production workloads.
2. Set **aggressive auto-termination** on all-purpose/interactive clusters (e.g., 15–30 min idle timeout) to kill forgotten-but-running dev clusters.
3. Use **spot instances** for fault-tolerant worker capacity (Part 10).
4. Right-size node types and autoscale ranges to the actual workload shape (Part 9) instead of copy-pasting a "big cluster" config everywhere.
5. Enable **Photon** selectively where profiling shows a net cost win (Part 3 §8).
6. Fix **skew/spill** (Part 3 §7) — wasted compute-hours from a slow, unoptimized job are a direct, avoidable cost, often bigger than any infra-selection lever.
7. Use `OPTIMIZE`/compaction and proper partitioning/Z-order/liquid clustering (referenced here, detailed in your Delta Lake module) to reduce bytes scanned per query — directly reduces both runtime (→ DBU-hours) and, for SQL warehouses, query cost.
8. **Tag everything** (§11.4) so waste is *visible* and attributable — you can't optimize what you can't see per-team/per-project.

### 11.4 Tagging for Cost Attribution
Apply **custom tags** (key-value pairs, e.g., `team=data-eng`, `project=customer360`, `env=prod`) at:
- **Cluster creation** (`custom_tags` field in cluster config/policy).
- **Job definition** level (tags propagate to the job cluster it spins up).
- **SQL Warehouse** configuration.

These tags flow into `system.billing.usage.custom_tags` (Part 2 §4.3), enabling per-team/per-project chargeback reporting — and on the cloud-provider side, the same tags typically propagate to the underlying VM resources too, so they also show up in **Azure Cost Management** tag-based cost views, giving a consistent tagging story across both Databricks-native and cloud-native cost tools. **Cluster policies** can *enforce* mandatory tags (block cluster creation without a `cost_center` tag, for example) — a governance pattern worth knowing for the Professional exam's cost-governance angle.

### 11.5 Where else
Directly parallel to **Azure resource tagging + Cost Management + Budgets/Alerts** — if you've set up cost alerts or chargeback tagging in Azure, this is the identical practice applied inside Databricks' own billing model, then reconciled against the shared underlying Azure spend.

### 11.6 Free Edition / Local
Free Edition has no real billing behind it, so DBU-rate comparisons and tagging-driven chargeback reports are **not practically exercisable** — treat this as **theory + worked SQL example** (the query in Part 2 §4.3) to understand the pattern for the exam. Locally, there's no DBU concept at all (you're not being billed per compute unit; it's just your own hardware) — this section is inherently a "understand conceptually" topic outside a paid Databricks account.

### 11.7 Edge Cases
1. **Serverless workloads and tag support**: tag propagation/support for serverless compute has historically lagged behind classic clusters in some Databricks releases — always verify a given serverless SKU actually surfaces your custom tags in `system.billing.usage` before relying on it for chargeback; don't assume feature parity with classic clusters by default.
2. **DBU cost looks fine per-job but total bill is high**: often caused by **many small, forgotten all-purpose clusters** left running (no auto-termination) rather than any single expensive job — audit via `system.compute.clusters` + `system.billing.usage` joined, looking for high idle-duration clusters.
3. **Tags applied only after the fact**: as noted in Part 2 §4.7, tags are **not retroactive** — historical usage before a tag was added won't be attributable; enforce tagging via **cluster policies at creation time**, not as a cleanup afterthought.
4. **Photon/Serverless premium misjudged**: teams sometimes disable Photon or avoid serverless purely because the *sticker* DBU rate looks higher, without measuring net job duration — always compare **total cost = duration × rate**, not rate alone.

---
*(Continue to D8_05_Troubleshooting_Playbook_Lakehouse_Monitoring_Scenarios.md)*
