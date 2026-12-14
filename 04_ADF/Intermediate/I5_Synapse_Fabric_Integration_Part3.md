# Module I5 — Integration with Synapse, Fabric & Other Azure Services (Part 3 of 3 — Final)

Continuing from Part 2. Covered so far: Synapse Pipelines vs ADF, Copy into Synapse dedicated/serverless SQL pool, Linked service to Synapse Analytics, REST/HTTP connector patterns, Azure Function activity, Logic Apps integration for approvals/notifications.

**New resource for this part:** an Event Grid Topic (Basic tier — billed per million operations, effectively free at practice volume) and reuse of your existing Storage Queue/Service Bus-equivalent for the trigger exercise. No SAP/Salesforce/Cosmos DB accounts are provisioned — Subtopic 8 is explicitly **awareness-level**, not hands-on, since standing up real SAP/Salesforce environments is outside the scope (and cost budget) of a learning exercise.

---

## Subtopic 7 — Service Bus & Event Grid-Triggered Pipelines

### WHAT
This covers **event-driven pipeline triggering** — instead of a pipeline running on a fixed schedule (Tumbling Window/Schedule trigger) or being manually invoked, it starts automatically in reaction to something happening elsewhere in Azure: a **Storage Event trigger** (a blob lands in a container — technically Event-Grid-powered under the hood), a genuine **Event Grid custom topic** event (any custom application publishes an event), or a **Service Bus** message arriving on a queue/topic (typically bridged into ADF via Logic Apps or Azure Functions, since ADF has no fully native Service-Bus-triggered pipeline trigger type as of this writing).

### WHY
Schedule-based triggers waste time (checking every 15 minutes for a file that might arrive anywhere in that window means up to 15 minutes of unnecessary latency) and waste compute (running a "check if anything's new" pipeline on a fixed cadence even when nothing changed). Event-driven triggering is how real near-real-time ingestion pipelines actually work — "the moment a file lands, processing starts" — and is a core building block of any streaming-adjacent or low-latency batch architecture. It's also one of the more commonly under-known ADF features among candidates who've only used schedule triggers, so demonstrating fluency here is a good differentiator.

### WHERE ELSE
- AWS S3 Event Notifications → Lambda, or EventBridge rules → Step Functions, are the direct cross-cloud analogues of an ADF Storage Event trigger.
- Kafka consumer groups reacting to new messages on a topic are the general "event arrives, work happens" pattern that Event Grid/Service Bus triggering implements at the Azure-PaaS level instead of a self-managed message broker.
- Any webhook-receiving system (GitHub Actions triggered by a push event, Stripe webhooks triggering order-fulfillment logic) is architecturally the same "external event → automatic downstream workflow" shape.

### HOW — build it step by step

**Step 1 — Storage Event Trigger (the most common ADF event trigger in practice).**
Author → **Triggers** (left rail, below Pipelines) → **+ New** → Type: **Storage events** → Storage account: `stadflearningdev` → Container: `raw` → Blob path begins with: `I5/incoming/` → Blob path ends with: `.csv` → Event: **Blob created** → Save (this creates the underlying Event Grid subscription automatically — you don't need to touch Event Grid directly for this specific scenario, which is why it's the most commonly used entry point).

Attach this trigger to a pipeline (any existing Copy pipeline, e.g., adapt `PL_I2_CopyGeneric` from Module I2 to accept the triggering blob's path via `@trigger().outputs.body.folderPath` / `@trigger().outputs.body.fileName` system variables) → Publish.

**Step 2 — Test it.** Upload a new file to `raw/I5/incoming/test.csv` (Portal or CLI) → within roughly a minute, check **Monitor** → **Trigger runs** → confirm a new pipeline run was kicked off automatically, with no manual trigger and no schedule involved.

**Step 3 — Custom Event Grid Topic (for application-level events, not just storage).**
```bash
az eventgrid topic create --name evgt-adf-learning --resource-group rg-adf-learning --location eastus
```
Author → Triggers → **+ New** → Type: **Custom events** → Event Grid Topic: `evgt-adf-learning` → configure a subject-filter (e.g., `Subject begins with: order.` ) → Save, attach to a pipeline, Publish.

Publish a test event via CLI to prove it end-to-end:
```bash
TOPIC_ENDPOINT=$(az eventgrid topic show --name evgt-adf-learning --resource-group rg-adf-learning --query endpoint -o tsv)
TOPIC_KEY=$(az eventgrid topic key list --name evgt-adf-learning --resource-group rg-adf-learning --query key1 -o tsv)

curl -X POST $TOPIC_ENDPOINT \
  -H "aeg-sas-key: $TOPIC_KEY" \
  -H "Content-Type: application/json" \
  -d '[{"id":"1","eventType":"order.created","subject":"order.created","eventTime":"2026-09-09T00:00:00Z","data":{"orderId":9001},"dataVersion":"1.0"}]'
```
Check Monitor → Trigger runs again to confirm the pipeline fired from this custom application event, not a storage change.

**Step 4 — Service Bus (bridged pattern, since there's no native ADF Service Bus trigger).**
Explain/document rather than fully build (to control cost and complexity): the standard pattern is **Service Bus queue/topic → Logic App (Service Bus trigger connector, natively supported) → Logic App calls the ADF pipeline's REST-triggered endpoint** (via ADF's **"Invoke a pipeline with a custom event"** approach, or more commonly, the Logic App simply calls the **Create Pipeline Run** REST API directly using a Managed-Identity-authenticated HTTP action). If you want the hands-on version: reuse `logic-adf-learning-approval` from Subtopic 6, add a **"When a message is received in a queue (auto-complete)"** Service Bus trigger action at the front of a *new* Logic App workflow, and have its next action call `https://management.azure.com/subscriptions/{sub}/resourceGroups/rg-adf-learning/providers/Microsoft.DataFactory/factories/adf-learning-dev/pipelines/{pipelineName}/createRun?api-version=2018-06-01` via an HTTP action authenticated with the Logic App's own Managed Identity (granted `Data Factory Contributor` role on the factory).

### EDGE CASES & Gotchas
- **Storage Event triggers require the storage account to be in the same Azure AD tenant as ADF**, and (as of current documentation) only work with **General Purpose v2** or **Data Lake Storage Gen2** accounts — an older General Purpose v1 storage account silently cannot be used as a Storage Event trigger source, which is a real "why doesn't the dropdown show my storage account" support issue.
- **Event Grid subscriptions created by an ADF Storage Event trigger live outside ADF** — deleting the ADF trigger from Studio does clean up the underlying Event Grid subscription automatically in the current experience, but if you ever manually create a competing custom Event Grid subscription against the same storage account/container, you can end up with duplicate/overlapping event delivery and double-triggered pipeline runs — a subtle debugging trap if you don't check the Event Grid subscriptions list directly (Portal → Storage Account → Events) when troubleshooting "why did this pipeline run twice."
- **Trigger-to-pipeline-start latency is typically seconds-to-low-minutes, not instantaneous** — Event Grid delivery plus ADF's own trigger-polling/dispatch adds real (small but nonzero) latency; don't promise sub-second reactivity to stakeholders based on this pattern.
- **A pipeline attached to multiple trigger types (schedule + storage event) needs each trigger's parameter-binding handled independently** — `@trigger().outputs.body...` system variables differ in shape between a Storage Event trigger and a Schedule trigger (which has no such blob-path payload at all); a pipeline designed to be triggered both ways needs conditional logic (or separate parameter defaults) to avoid an expression-evaluation error when the "wrong" trigger type fires it.
- **Service Bus's true production strength (ordering, sessions, dead-lettering, exactly-once-ish delivery semantics via duplicate detection) is not something the Logic-App-bridge pattern automatically inherits** — the bridge is a convenience integration, not a guarantee that Service Bus's stronger delivery semantics propagate all the way through to the ADF pipeline run; if exactly-once processing genuinely matters, that logic needs to be built explicitly (e.g., idempotent pipeline design, a dedup check against a control table) regardless of which message broker sits upstream.

---

## Subtopic 8 — Azure SQL / Cosmos DB / Salesforce / SAP Connector Awareness

### WHAT
This is explicitly an **awareness-level** subtopic — you're not standing up a Cosmos DB account, a Salesforce org, or an SAP system (all real cost/access barriers for a personal learning environment). Instead, the goal is: know each connector's *authentication model*, *its most important non-obvious configuration option*, and *the #1 gotcha* well enough to speak credibly about it in an interview or scope a real integration project, even without hands-on practice this module.

### WHY
No real data engineer touches every connector ADF supports (there are 90+) — but every data engineer is expected to be able to reason about an unfamiliar connector quickly by asking the right questions (auth model? incremental read support? write-back capability? rate limits?). This subtopic builds that transferable "how do I evaluate a new connector" reflex using four connectors chosen specifically because they represent four very different integration shapes: a native Azure relational DB, a native Azure NoSQL DB, a SaaS CRM API, and a legacy enterprise ERP system.

### WHERE ELSE
- This "evaluate a new connector/integration quickly using a standard checklist" skill is exactly what you'll do the first time your team is asked to integrate with any *95th* connector not covered in training — Workday, NetSuite, a partner's custom API. The checklist (auth / read patterns / write patterns / rate limits / gotchas) generalizes to literally any new source.

### Connector-by-connector awareness notes

**Azure SQL Database** (you've used this extensively already, in I2 and elsewhere)
- **Auth**: SQL auth, Managed Identity, Service Principal, Azure AD interactive (dev-only).
- **Key config**: partition options for parallel Copy reads (`Physical partitions of table` or `Dynamic range` on a numeric/date column) — critical for large-table performance.
- **#1 gotcha**: without partitioning configured, a large-table Copy runs as a single-threaded read regardless of how many DIUs you allocate — DIU parallelism applies to file-based sinks/sources more directly than to a single unpartitioned SQL read.

**Cosmos DB (SQL/Core API most common)**
- **Auth**: Account key (simplest, but a very powerful key — grants full account access) or Managed Identity/AAD (RBAC-scoped, preferred in production) via Cosmos DB's native RBAC data-plane roles.
- **Key config**: **Request Units (RU/s)** — every read/write consumes RUs, and Copy activities reading/writing at high volume can throttle (`429 Too Many Requests`) if RU/s provisioning is too low for the parallelism ADF is attempting; ADF's Cosmos DB sink has a **"Write throughput budget"** setting specifically to cap how aggressively it consumes RUs.
- **#1 gotcha**: treating Cosmos DB like a relational table with a fixed schema — real Cosmos DB documents are often semi-structured/nested JSON, and the ADF Copy activity's default flattening behavior can produce unexpected column explosion or nulls if the document shapes vary between items; always sample real document shapes before designing the sink schema.

**Salesforce**
- **Auth**: OAuth2 (username/password + security token flow, or the newer OAuth2 JWT Bearer flow for service-to-service without a stored user password) — Salesforce enforces API version compatibility, so the Linked Service's Salesforce API version setting matters and can silently break after a Salesforce org upgrade if left on an old default.
- **Key config**: **SOQL query** support directly in the Copy activity's source, plus native support for Salesforce's **bulk API** for large extracts (much faster than the standard REST API for high-row-count objects).
- **#1 gotcha**: Salesforce API call limits are org-license-tier-based (a daily cap on total API calls across ALL integrations hitting that org, not just ADF) — a poorly designed ADF pipeline (e.g., one Copy activity per object per run without incremental filtering) can burn through a customer's entire daily Salesforce API allotment and break other integrations (their marketing tool, their support desk sync) that share the same org's API budget. Always ask what else calls this Salesforce org before designing call frequency/volume.

**SAP** (ADF supports several distinct SAP connectors: SAP ECC, SAP HANA, SAP BW, SAP Table, SAP CDC)
- **Auth**: typically requires a **Self-hosted Integration Runtime** (SAP systems are almost always on-prem or in a private network, rarely directly internet-reachable) plus SAP-specific client libraries/drivers installed on the SHIR machine (e.g., SAP .NET Connector for certain connector types).
- **Key config**: choosing the *right* SAP connector type matters a lot — SAP Table connector reads raw tables (fast, but you lose SAP's business-logic layer and must replicate any derived/calculated fields yourself); SAP CDC (Change Data Capture) connector is the modern preferred choice for incremental extraction directly from SAP's own extraction framework (ODP), avoiding full-table-scan reloads.
- **#1 gotcha**: SAP systems are frequently mission-critical transactional systems with very limited tolerance for extraction load — an ADF pipeline doing large, unthrottled reads against a production SAP ECC table during business hours can measurably degrade the SAP system's own transactional performance; SAP integrations almost always need explicit scheduling windows (off-peak hours) and close coordination with the SAP Basis/functional team, which is as much an organizational/process consideration as a technical one.

### EDGE CASES & Gotchas (general, across all four)
- **"Does this connector support incremental reads, or only full extracts?" is the single most important question to ask before designing any new-connector integration** — Cosmos DB (via `_ts`/change feed), Salesforce (via `SystemModstamp` filtering or native CDC), and SAP CDC all support genuine incremental extraction; a "SAP Table" connector reading a plain table generally does not (you'd need to hand-roll a watermark column approach, same as Module I2's watermark pattern, if the underlying table even has a reliable modified-date column).
- **Licensing/cost of the source system itself is often the real constraint, not ADF** — Salesforce and SAP API access frequently has its own separate licensing tiers and costs entirely outside of Azure billing; "can we even call this API at the volume we need" is sometimes a procurement conversation before it's an engineering one.
- **Self-hosted IR sizing for on-prem connectors (SAP, on-prem SQL Server) is a real scaling constraint** — every one of these connectors that requires SHIR inherits all of Module I2's Subtopic 9 (Scaling) concerns about SHIR throughput being the actual bottleneck, not ADF's cloud-side service.
- **A connector's "awareness-level" status doesn't mean "unlikely to be asked about"** — SAP and Salesforce integration questions are extremely common in enterprise-data-engineering interviews specifically *because* most candidates haven't hands-on tested them (for the same access/cost reasons you're skipping hands-on practice here) — being able to correctly describe the SHIR requirement, the incremental-extraction question, and the "don't hammer a production transactional system" concern for SAP specifically will put you ahead of candidates who only know cloud-native connectors.

---

## Subtopic 9 — Microsoft Fabric Data Factory Awareness & Migration Path

### WHAT
**Microsoft Fabric Data Factory** is officially positioned by Microsoft as the next generation of Azure Data Factory — it retains ADF's pipeline engine and expression language but runs inside the unified Fabric SaaS platform (built on **OneLake**, Fabric's single shared data lake underlying every Fabric workload — Warehouse, Lakehouse, Power BI, Spark, etc.), with several concrete architectural simplifications versus classic ADF.

### WHY
Even though you've spent this whole module on ADF/Synapse, the honest state of Microsoft's roadmap in 2026 is that **Fabric is the strategic direction**, and being able to speak to *why* a team would migrate (or deliberately choose not to yet) is now a standard part of any Azure data-engineering conversation — whether you're interviewing at a company already on Fabric, one mid-migration, or one that's consciously staying on ADF/Synapse for good reasons. Refusing to learn Fabric because "I already know ADF" is exactly the kind of stagnation a hiring panel is trying to screen against in a senior hire.

### WHERE ELSE
- This "vendor announces a converged next-gen platform, existing tool remains supported during a long transition window" pattern isn't unique to Microsoft — AWS's Redshift Serverless-first messaging vs. classic provisioned clusters, or Google's BigQuery Omni positioning, follow similar "here's where we want you to end up, but your current tool still works" trajectories. The skill of evaluating "should we migrate now, later, or never" transfers directly.

### Key facts to know (current as of this module, verified via web search against current Microsoft documentation)

- Fabric Data Factory **eliminates Azure Integration Runtimes as a concept entirely** — compute is managed automatically within a **Fabric capacity** (Fabric's own unit of purchased compute, shared across all Fabric workloads in a workspace, not just Data Factory) rather than the ADF model of explicitly provisioned/self-hosted Integration Runtimes.
- For on-premises connectivity, the **On-Premises Data Gateway (OPDG)** — the same gateway technology Power BI has long used — replaces ADF's **Self-hosted Integration Runtime**.
- **No separate publish step** — Fabric pipelines are authored directly in the Fabric portal and can be saved/executed immediately, unlike ADF's explicit "Publish all" step (or Git-mode collaboration-branch-then-publish flow).
- **Linked Services and Datasets are replaced by "Connections" and inline data properties within activities** — a genuinely different authoring model, not just a renamed one; expect a real relearning curve here even for experienced ADF users, since the object model itself (not just the branding) has changed.
- Fabric introduces **native activities with no ADF/Synapse equivalent**: Office 365 Outlook email actions, Teams messaging actions, Fabric semantic-model refresh activities, Fabric notebook activities, an Invoke-SSIS activity (preview), and Lakehouse maintenance activities (preview) — several of these directly replace what you built by hand in Subtopic 6 (Logic Apps for notifications) with a native in-pipeline action.
- Microsoft provides an official **migration assistant** that automates converting existing ADF/Synapse pipelines into Fabric Data Factory pipelines, converts Linked Services into Fabric Connections, and — importantly — **disables migrated triggers by default**, so a migration doesn't silently start double-running production workloads; validation stays in the migrating team's control before flipping triggers live.
- **Pipeline migration is consistently described as the lowest-risk starting point** of a broader Synapse/ADF-to-Fabric migration, specifically because Synapse Pipelines and Fabric Data Factory are architecturally similar (both descend from the same ADF pipeline engine) — Spark/notebook migration and dedicated-SQL-pool-to-Fabric-Warehouse migration are considered progressively higher-effort, higher-risk steps that typically come later in a phased migration.

### Migration decision framework (mirrors Subtopic 1's ADF-vs-Synapse framework, one level up)

| Signal favoring **staying on ADF/Synapse** | Signal favoring **migrating to Fabric** |
|---|---|
| Large existing pipeline estate with mature CI/CD you'd have to rebuild (real-world quotes exist in the $100k+ range for large estates) | Greenfield project with no existing investment to protect |
| Need for fine-grained per-pipeline cost attribution via Azure Cost Management (Fabric capacity is a shared, harder-to-attribute-per-pipeline cost model) | Organization is already consolidating BI/warehouse/Spark workloads onto Fabric for other reasons — pipelines joining the same platform reduces overall tool sprawl |
| Team lacks bandwidth for the OPDG/SHIR migration + Connections-model relearning curve right now | Want access to Fabric-only native activities (Teams/Outlook actions, Copilot-assisted pipeline authoring, native semantic-model refresh) without hand-building Logic-App bridges |
| Regulatory/governance processes are already built around ADF's specific RBAC/networking model and would need re-validation under Fabric's capacity/workspace model | Willing to invest in a phased migration, starting with the lower-risk pipeline layer first, deferring warehouse/Spark migration |

### HOW — practical awareness exercise (no new resources required)

**Step 1 — If you have Fabric trial access** (Fabric offers a free trial capacity), open the Fabric portal, create a workspace, and open **Data Factory** inside it — compare its pipeline canvas directly against ADF Studio's, specifically noting the absence of a separate "Publish" button and the "Connections" terminology replacing "Linked Services."

**Step 2 — If you don't have Fabric trial access**, at minimum read through Microsoft's official ADF/Synapse-to-Fabric migration guidance and the migration-assistant documentation closely enough to describe, unprompted, the 5 key facts listed above in an interview setting.

**Step 3 — Write a one-page migration-readiness assessment** for your own (practice) ADF factory as if you were advising a real team: would you recommend migrating `adf-learning-dev` to Fabric today? Justify using the decision framework table above. Save this as `fabric-migration-assessment.md` in your module folder — this doubles as a genuinely good interview-prep artifact ("tell me about a migration decision you've reasoned through").

### EDGE CASES & Gotchas
- **"Fabric is the next generation of ADF" is Microsoft's framing, not a statement that ADF is being deprecated or shut down** — as of current guidance, ADF and Synapse remain fully supported; don't overstate the urgency of migration in an interview answer, since "ADF is going away soon" is currently an inaccurate claim that would undermine your credibility rather than demonstrate awareness.
- **The Connections-vs-Linked-Services model change is bigger than it sounds** — teams that assume Fabric migration is "just re-pointing the same pipelines at a new place" are often surprised by how much of their parameterization patterns (Module I2's entire dynamic-linked-service approach, for instance) need re-architecting around Fabric's inline-connection-properties model rather than a first-class parameterized Linked Service object.
- **Fabric capacity is a shared, poolable resource across ALL Fabric workloads in a workspace** — a expensive/slow Spark job or a heavy Power BI semantic model refresh in the same capacity can starve your Data Factory pipeline runs of compute, a resource-contention dynamic that has no equivalent in classic ADF (where Data Factory's compute is entirely separate from, say, a Synapse Spark pool's compute unless you've explicitly wired them together).
- **Migration-assistant automation reduces effort but doesn't eliminate the need for validation** — the tool converting Linked Services to Connections and disabling triggers by default is explicitly designed to keep a human in the loop before anything goes live; treating an automated migration as "done" without re-testing each migrated pipeline's actual runtime behavior is a real production-risk shortcut some teams are tempted to take under migration deadline pressure.
- **This is a fast-moving area** — Fabric's feature set (and the ADF-parity gaps) has been changing quickly through 2025–2026; if you're asked about this in an interview or need to make a real recommendation, explicitly caveat that you'd verify current Fabric Data Factory capabilities against Microsoft's latest documentation before finalizing any migration recommendation, rather than presenting your Jan-2026-era knowledge as necessarily still complete.

---

## End-of-Module Git Workflow

**Step 1 — Export/organize artifacts.**
```
/modules/I5-synapse-fabric-integration/
    /pipelines/
        PL_I5_CopyToSynapseDedicated.json
        PL_I5_RestPatterns.json
        PL_I5_ApprovalGate.json
    /datasets/
        DS_REST_Posts.json
        (Synapse sink datasets)
    /linkedservices/
        LS_Synapse_Serverless.json
        LS_Synapse_Dedicated.json
        LS_REST_JsonPlaceholder.json
        LS_Func_AdfLearning.json
    /synapse-pipelines/
        (exported Synapse Studio pipeline JSON, if built)
    /functions/
        ValidateCustomerRow/  (function code)
    /logicapps/
        logic-adf-learning-approval.json  (Logic App workflow definition, exported via Portal -> Logic app code view)
    fabric-migration-assessment.md
    README.md
```

**Step 2 — Commit and push.**
```bash
git add modules/I5-synapse-fabric-integration/
git commit -m "I5: Synapse/Fabric/Function/Logic Apps/Event Grid integration patterns"
git push origin feature/I5-synapse-fabric-integration
```

**Step 3 — PR and merge.**
```bash
gh pr create --base main --head feature/I5-synapse-fabric-integration \
  --title "I5: Integration with Synapse, Fabric & Other Azure Services" \
  --body "Adds ADF<->Synapse dedicated/serverless copy patterns, REST/Function/Logic Apps integration, Event Grid/Storage-event triggering, connector awareness notes, and a Fabric migration readiness assessment."
gh pr merge --squash
git checkout main && git pull origin main
git branch -d feature/I5-synapse-fabric-integration
```

---

## Cleanup / Pause Steps (Cost Control — do this now)

1. **Confirm the Synapse dedicated pool is paused** (should already be, from Part 1, but verify again — this is the single biggest cost risk in the whole module):
   ```bash
   az synapse sql pool show --name dwpool-adf-learning --workspace-name syn-adf-learning-dev --resource-group rg-adf-learning --query status
   ```
   If it doesn't return `Paused`, pause it now.

2. **If you're done with Synapse for a while, delete the dedicated pool entirely** (workspace + serverless pool cost nothing at rest, so only the dedicated pool needs this):
   ```bash
   az synapse sql pool delete --name dwpool-adf-learning --workspace-name syn-adf-learning-dev --resource-group rg-adf-learning --yes
   ```
   Recreate later from the CLI command in Part 1 when you need it again — it's a 5-minute operation.

3. **Function App (Consumption plan) costs nothing at rest** — no cleanup action strictly required, but if you want to fully zero it out:
   ```bash
   az functionapp delete --name func-adf-learning-dev --resource-group rg-adf-learning
   az storage account delete --name stadflearningfunc --resource-group rg-adf-learning --yes
   ```

4. **Logic Apps (Consumption) cost nothing at rest** (billed only per triggered run) — safe to leave `logic-adf-learning-approval` in place; delete only if you want a fully clean subscription:
   ```bash
   az logic workflow delete --name logic-adf-learning-approval --resource-group rg-adf-learning --yes
   ```

5. **Event Grid Topic (Basic tier)** — negligible cost (per-million-operations billing, you fired a handful of test events) but delete if you want zero footprint:
   ```bash
   az eventgrid topic delete --name evgt-adf-learning --resource-group rg-adf-learning
   ```

6. **Leave the Synapse workspace shell itself** (`syn-adf-learning-dev`) in place — it costs nothing idle and you'll likely reuse it in later modules; only delete it if you're certain you won't touch Synapse again soon.

---

## Mastery Check

### Recap — every subtopic covered in Module I5
1. ✅ Synapse Pipelines vs ADF: overlap and when to use which — decision framework, shared engine vs. native-integration differences
2. ✅ Copy into Synapse dedicated/serverless SQL pool — PolyBase fast-load path, external tables on serverless, billing model differences
3. ✅ Linked service to Synapse Analytics — SQL auth vs Managed Identity, the two-layer (RBAC + SQL user) grant requirement
4. ✅ REST/HTTP connector patterns for APIs — Web activity vs. REST-dataset Copy pattern, pagination, OAuth2, Key Vault-backed API keys
5. ✅ Azure Function activity — custom-code escape hatch, sync timeout limits, Managed Identity auth, row-level validation pattern
6. ✅ Logic Apps integration for approvals/notifications — async poll-with-Until pattern, native Approvals connector, never block synchronously on humans
7. ✅ Service Bus & Event Grid-triggered pipelines — Storage Event triggers, custom Event Grid topics, Logic-App-bridged Service Bus triggering
8. ✅ Azure SQL / Cosmos DB / Salesforce / SAP connector awareness — auth models, incremental-read capability, the "ask what else shares this API budget" instinct
9. ✅ Microsoft Fabric Data Factory awareness & migration path — Connections model, OPDG, no-publish-step, migration-assistant behavior, staying-vs-migrating decision framework

### Practice Target — the artifacts you should have built
**15–20 integration exercises across Synapse/Function/Logic Apps/Event Grid**, specifically:
- A working PolyBase Copy into the dedicated pool + an external table on the serverless pool (Subtopic 2)
- A Managed-Identity-authenticated Linked Service to Synapse (Subtopic 3)
- At least one Web activity call + one REST-connector Copy activity against a real API (Subtopic 4)
- A deployed Azure Function called successfully from a pipeline, with branching on its response (Subtopic 5)
- A working async approval gate using Logic Apps + the Until/Wait poll pattern (Subtopic 6)
- A Storage Event trigger AND a custom Event Grid topic trigger, both proven to fire a pipeline (Subtopic 7)
- Your written `fabric-migration-assessment.md` (Subtopic 9)

If any of these are still unbuilt, that's your remaining practice list — the scenario questions below assume you've done at least the Synapse, REST, Function, and Event Grid hands-on pieces.

### 15 Scenario-Based Practice Questions (no answers shown — self-check only)

1. A stakeholder asks whether to build a new analytics platform's orchestration in "plain ADF" or "Synapse Pipelines." List the 3 questions you'd ask them before answering, and explain why each one matters to the decision.
2. Your Copy-into-dedicated-pool activity is taking far longer than expected, and the Sink tab shows "Bulk insert" as the copy method instead of PolyBase. What are two possible root causes, and how would you confirm which one applies?
3. Explain, precisely, why granting your ADF Managed Identity the `Synapse Administrator` role at the workspace level was NOT sufficient to let a Copy activity write to a dedicated pool table — what additional step was required, and why does Azure separate these two layers?
4. You need to call a partner's paginated REST API that returns a `next_page_token` in each response body (not in a header, not a simple offset). Describe how you'd configure the REST dataset's pagination rule for this shape, and name the one Microsoft resource you'd check to get the exact current syntax right.
5. A custom transformation needs to call a 3rd-party fraud-scoring SDK that has no ADF connector and involves a call that can occasionally take up to 5 minutes to return. Why is a synchronous Azure Function activity the wrong tool here, and what pattern would you use instead?
6. Design the exact flow (activities, in order) for a pipeline that must pause and wait for a business approval that might take up to 2 business days, without violating any Azure activity timeout limits.
7. Your Storage Event trigger fired a pipeline twice for what looks like a single file upload. Name two distinct root causes that could produce this symptom, and how you'd distinguish between them using the Portal.
8. A Salesforce integration you designed is being blamed for another team's marketing-automation tool suddenly failing to sync. What Salesforce-specific resource constraint is most likely responsible, and what question should you have asked before building your pipeline?
9. Explain why a "SAP Table" connector reading directly from a production SAP ECC table at 2pm on a business day is a design red flag, even if the ADF-side configuration is technically correct.
10. A Cosmos DB sink Copy activity starts throwing `429 Too Many Requests` errors partway through a large load. Name the Cosmos DB concept responsible, and the specific ADF sink setting you'd adjust first.
11. Your organization has 400 existing ADF pipelines with a mature Azure DevOps CI/CD setup. A vendor pitches an immediate full migration to Microsoft Fabric. What's your recommended response, and what specific evidence from this module's decision framework would you cite?
12. Name the three concrete architectural differences between classic ADF and Fabric Data Factory that would require actual pipeline rework during a migration, not just a rename.
13. You're asked to trigger an ADF pipeline the moment a message lands on a Service Bus topic. Since there's no native ADF Service Bus trigger, sketch the bridging architecture you'd use, including which service authenticates to which using what identity type.
14. A teammate proposes using the REST connector's Copy activity (not a Web activity) to call a partner's "check order status" endpoint that returns a single small JSON object and is meant to gate a downstream If Condition. Why is this the wrong activity choice, even though it would technically work?
15. Your Fabric migration-readiness assessment concludes "not now" for your organization. Write the two strongest, most specific pieces of evidence you'd put in that assessment to defend the decision to a director who's been reading about Fabric's growth numbers and is pushing for immediate migration.

### "You are ready for the next module if..." Checklist

- [ ] You can, unprompted, give the ADF-vs-Synapse-Pipelines decision framework and name at least 2 signals pointing each way.
- [ ] You've successfully loaded data into both a Synapse dedicated pool (via PolyBase) and queried a serverless pool via an external table, and you can explain the billing-model difference between them without hesitating.
- [ ] You can explain the two-layer (Azure RBAC + SQL-level user) permission model required for Managed-Identity-authenticated access to Synapse, from memory.
- [ ] You've called a real external REST API from a pipeline using both a Web activity and a REST-dataset Copy activity, and can explain when to use which.
- [ ] You've deployed and successfully called an Azure Function from a pipeline, and know its hard timeout ceiling.
- [ ] You've built a working async approval-gate pattern using Logic Apps that does NOT synchronously block on human response time.
- [ ] You've proven at least one event-driven trigger (Storage Event or custom Event Grid topic) firing a pipeline with no schedule involved.
- [ ] You can name the auth model, one key config option, and the #1 gotcha for Cosmos DB, Salesforce, and SAP connectors, even without having built them.
- [ ] You can list at least 3 concrete Fabric Data Factory differences from classic ADF and correctly state that ADF/Synapse remain supported (not deprecated).
- [ ] You've committed and merged this module's artifacts to `main`, and confirmed the Synapse dedicated pool is paused or deleted.

---

## Final Module I5 Progress Tracker

| # | Subtopic | Status |
|---|---|---|
| 1 | Synapse Pipelines vs ADF: overlap and when to use which | ✅ Done |
| 2 | Copy into Synapse dedicated/serverless SQL pool | ✅ Done |
| 3 | Linked service to Synapse Analytics | ✅ Done |
| 4 | REST/HTTP connector patterns for APIs | ✅ Done |
| 5 | Azure Function activity | ✅ Done |
| 6 | Logic Apps integration for approvals/notifications | ✅ Done |
| 7 | Service Bus & Event Grid-triggered pipelines | ✅ Done |
| 8 | Azure SQL / Cosmos DB / Salesforce / SAP connector awareness | ✅ Done |
| 9 | Microsoft Fabric Data Factory awareness & migration path | ✅ Done |

**Module I5 complete.** When you're ready, send me the next module code + purpose + subtopics + practice target from your roadmap in the same format, and I'll start it the same way.
