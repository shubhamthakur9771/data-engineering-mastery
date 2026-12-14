# Module I5 — Integration with Synapse, Fabric & Other Azure Services (Part 2 of 3)

Continuing from Part 1. Covered so far: Synapse Pipelines vs ADF, Copy into Synapse dedicated/serverless SQL pool, Linked service to Synapse Analytics.

**No new billable Azure resources are required for this part** — Function Apps and Logic Apps at this practice scale run entirely within free monthly grants (Azure Functions Consumption plan: 1M free executions/month; Logic Apps Consumption: pay-per-action, but our exercises run a handful of times, effectively fractions of a cent).

---

## Subtopic 4 — REST/HTTP Connector Patterns for APIs

### WHAT
ADF's **Web activity** and the **REST/HTTP dataset+linked-service pair** (used inside a Copy activity) are two different ways of talking to an external HTTP API — the Web activity is for *control-flow* calls (call an API, get a status/response, branch on it) whereas the REST connector inside a Copy activity is for *data-movement* calls (pull a JSON payload from an API and land it as a file/table, potentially paginating through thousands of records).

### WHY
APIs are everywhere in real integration work — SaaS platforms (Salesforce, HubSpot, Stripe), internal microservices, partner data feeds — and knowing precisely when to reach for a simple Web activity versus the full REST dataset/Copy pattern (with pagination, OAuth, retry policies) is a daily skill for any integration-focused data engineer. This is also the subtopic most likely to appear as a live coding/whiteboard exercise in interviews ("call this API and land the response"), because it's easy to demo in 15 minutes and reveals a lot about how carefully a candidate handles auth, pagination, and error cases.

### WHERE ELSE
- Every modern SaaS-to-warehouse ELT tool (Fivetran, Airbyte, Stitch) is, under the hood, a fleet of REST-connector-with-pagination-and-OAuth implementations exactly like what you're about to build manually — understanding this by hand demystifies what those tools are actually doing.
- Postman/curl-based API testing skills map directly onto configuring the REST dataset's headers/auth/pagination rules in ADF.
- Webhooks and callback patterns (a partner system calling *your* API) are the inverse of this subtopic and are covered from ADF's receiving side in Subtopic 7 (Event Grid/Service Bus triggers).

### HOW — build it step by step

**Step 1 — Simple control-flow call with Web activity.**
Author → new pipeline `PL_I5_RestPatterns` → drag **Web** activity (under General) → rename `WEB_CheckApiHealth`.
- **Settings** tab → URL: `https://jsonplaceholder.typicode.com/posts/1` (a free public test API, no auth needed) → Method: `GET`.
- Debug it → inspect the **Output** pane — you'll see the full JSON response body under `output`, plus `output.ADFWebActivityResponseHeaders`.
- Add a downstream **If Condition** activity checking `@equals(activity('WEB_CheckApiHealth').output.id, 1)` to show how you'd branch pipeline logic based on an API's response — this is the core "control-flow API call" pattern (e.g., "check if a source system's health endpoint is green before starting a big ingestion run").

**Step 2 — Data-movement call with the REST connector + Copy activity.**
Author → Linked services → **+ New** → search "REST" → Name: `LS_REST_JsonPlaceholder` → Base URL: `https://jsonplaceholder.typicode.com` → Authentication type: `Anonymous` (for this public demo; production APIs almost always need one of: Basic, Anonymous+API-key-in-header, OAuth2 Client Credentials, or AAD) → Create.

Author → Datasets → **+ New** → REST → Name: `DS_REST_Posts` → Linked service: `LS_REST_JsonPlaceholder` → Relative URL: `/posts` → Request method: GET.

Back in `PL_I5_RestPatterns`, add a **Copy data** activity, `CPY_PullPostsToLake` → Source: `DS_REST_Posts` → Sink: a JSON dataset pointed at `raw/I5/posts_output.json` in your ADLS account → Debug → confirm the file lands with the full array of ~100 posts from the API.

**Step 3 — Add pagination awareness (conceptual, since this test API doesn't paginate).**
Open `DS_REST_Posts`'s Linked Service or the Copy activity's Source tab → note the **Pagination rules** field (available on the REST dataset's Source settings inside a Copy activity). A typical real-world pagination rule looks like:
```
AbsoluteUrl : $.next_page_url
```
or, for offset-based APIs:
```
QueryParameters.offset : RANGE:0:1000:100
```
Explain (write this into your own notes) which pagination style (cursor/next-link vs. offset/limit vs. page-number) your future real API sources are likely to use, since this determines which pagination rule syntax applies.

**Step 4 — Add an API-key-secured call using Key Vault (best practice pattern).**
If you have a free-tier API key from any service (e.g., OpenWeatherMap's free tier), create a Key Vault secret for it, reference that secret in a new Linked Service's **Auth headers** section using `@{linkedService().apiKey}` bound to a Linked-Service parameter that itself resolves from Key Vault (same secret-reference chain pattern you learned for SQL passwords back in Module I2/A-series) — never hardcode an API key directly into a Linked Service's plain text fields.

### EDGE CASES & Gotchas
- **Web activity has a 1MB response size limit and a fixed timeout** (default ~1 minute, up to a max configurable ceiling) — it is NOT meant for pulling bulk data; if a "Web activity" call is returning large payloads or timing out, that's the signal you should have used the REST-dataset-plus-Copy-activity data-movement pattern instead.
- **Web activity in the classic Azure IR runs from Microsoft's shared outbound IP ranges** — many partner APIs allowlist specific IPs; if a partner asks "what IP will you call from," you need either a fixed IP via an Azure Integration Runtime with a static IP configuration, or route the call through a Self-hosted IR / Azure Function with a known outbound IP.
- **OAuth2 Client Credentials flow support exists natively on the REST linked service** (Authentication type: `OAuth2ClientCredential`) — don't reinvent token-fetching with a separate Web activity + variable-passing hack unless the API uses a non-standard OAuth variant; check the native option first.
- **Pagination rule syntax is genuinely fiddly and varies per API shape** — this is one of the few areas where "read the exact Microsoft Learn REST connector page for the current pagination rule syntax" is more reliable than trusting memory, because the exact rule keywords (`AbsoluteUrl`, `QueryParameters.<name>`, `Headers.<name>`, `RANGE:`) are easy to misremember and fail silently (returning only page 1 with no error).
- **Rate limiting isn't handled automatically** — ADF's Copy activity has a general retry policy (configurable retry count/interval) but doesn't natively understand a `Retry-After` header or API-specific rate-limit semantics; for aggressively rate-limited APIs, you often need a Web-activity-based polling loop with an explicit `Wait` activity and back-off logic rather than relying on the Copy activity's generic retry.
- **A JSON response that isn't a flat array needs a `collectionReference` mapping** — the REST dataset can pull elements out of a nested JSON structure (e.g., `{"data": {"items": [...]}}`) via the `Copy Activity → Source → collectionReference` setting; forgetting to set this on a nested-JSON API results in the Copy activity landing one row containing the *entire* response object instead of the actual array elements.

---

## Subtopic 5 — Azure Function Activity

### WHAT
The **Azure Function activity** lets a pipeline invoke a piece of **custom code** (any language a Function App supports: C#, Python, JavaScript, PowerShell) as a pipeline step — used whenever pipeline logic needs something ADF's built-in activities genuinely can't express: complex business logic, custom validation, calling an SDK that has no native ADF connector, or any transformation too intricate for expression-language/Data-Flow constructs.

### WHY
ADF is intentionally a low-code orchestration tool, not a general-purpose programming environment — and that's a feature, not a limitation, right up until you hit the ~10% of real-world requirements that genuinely need arbitrary code (a custom checksum algorithm, a proprietary SDK call, complex conditional business rules that would be an unreadable mess as nested ADF expressions). The Azure Function activity is the officially sanctioned escape hatch for that 10%, and knowing *when* to reach for it (vs. over-using Data Flows or under-using expressions) is itself a maturity signal.

### WHERE ELSE
- This "low-code orchestrator + code escape-hatch" pattern is universal: Step Functions + Lambda (AWS), Logic Apps + Azure Functions, Airflow's `PythonOperator` inside an otherwise declarative DAG.
- Any serverless-functions skill (AWS Lambda, Google Cloud Functions) transfers almost directly to Azure Functions — same "small, stateless, event/HTTP-triggered code unit" mental model.

### HOW — build it step by step

**Step 1 — Create a Function App (Consumption plan, free-grant tier).**
```bash
az storage account create --name stadflearningfunc --resource-group rg-adf-learning --sku Standard_LRS
az functionapp create \
  --name func-adf-learning-dev \
  --resource-group rg-adf-learning \
  --storage-account stadflearningfunc \
  --consumption-plan-location eastus \
  --runtime python \
  --functions-version 4 \
  --os-type Linux
```

**Step 2 — Write a simple HTTP-triggered function.** Locally (or via the portal's built-in editor, Functions → `+ Create` → HTTP trigger template), create a function `ValidateCustomerRow` that accepts a JSON body and returns a validation result:
```python
import json
import azure.functions as func

def main(req: func.HttpRequest) -> func.HttpResponse:
    body = req.get_json()
    errors = []
    if not body.get("CustomerName"):
        errors.append("CustomerName is required")
    if body.get("Country") not in ("India","USA","Spain","China","UAE"):
        errors.append(f"Unrecognized country: {body.get('Country')}")
    return func.HttpResponse(
        json.dumps({"isValid": len(errors) == 0, "errors": errors}),
        mimetype="application/json"
    )
```
Deploy it (`func azure functionapp publish func-adf-learning-dev` from the Azure Functions Core Tools CLI, or via VS Code's Azure Functions extension).

**Step 3 — Create the ADF Linked Service.**
Manage → Linked services → **+ New** → search "Azure Function" → Name: `LS_Func_AdfLearning` → Azure Function App URL: `https://func-adf-learning-dev.azurewebsites.net` → Authentication: **Function key** (retrieve from Portal → your Function App → Functions → `ValidateCustomerRow` → Function Keys → `default`) — or, better, **System Assigned Managed Identity** if you've configured the Function App to require AAD auth (more production-appropriate, avoids storing a function key as a secret at all).

**Step 4 — Add the Azure Function activity to a pipeline.**
Drag **Azure Function** activity onto canvas → rename `AZFN_ValidateCustomer` → Settings: Linked service: `LS_Func_AdfLearning` → Function name: `ValidateCustomerRow` → Method: POST → Body:
```json
{
  "CustomerName": "@{item().CustomerName}",
  "Country": "@{item().Country}"
}
```
(assuming this sits inside a ForEach over customer rows, reusing the I2-style pattern).

**Step 5 — Branch on the function's result.** Add an **If Condition**: `@equals(activity('AZFN_ValidateCustomer').output.isValid, true)` → True branch continues to the Copy activity; False branch routes to a logging/alert step.

### EDGE CASES & Gotchas
- **Azure Function activity has a hard 230-second (~3.8 min) response timeout** — this is a fixed platform limit on the *synchronous* HTTP call ADF makes; any function needing longer must be redesigned as async (return immediately with a job ID, poll a separate status endpoint via a Web activity + Until loop) — a frequent gotcha when someone tries to run a genuinely long-running custom transformation this way.
- **Consumption-plan Functions have a cold-start penalty** — the first call after a period of inactivity can take several seconds longer than subsequent warm calls; at high pipeline-call-frequency this is usually fine, but for latency-sensitive orchestration it's a reason some teams pay for a Premium plan (always-warm instances) instead.
- **Function key vs. Managed Identity auth is the same production-secret-hygiene story as everywhere else in this module** — a function key embedded in a Linked Service is a static secret that needs Key Vault protection at minimum; Managed Identity (with the Function App configured for AAD auth) avoids the secret entirely and is the preferred production pattern.
- **Don't use Azure Function activity as a substitute for Data Flows on genuinely large datasets** — the Function activity passes data through as a single HTTP request/response body (subject to typical HTTP payload size practicalities); it's designed for **row-level or small-batch custom logic** invoked from inside a ForEach, not for transforming millions of rows in one call — that's what Mapping Data Flows / Databricks are for.
- **Error responses from the function (4xx/5xx) fail the ADF activity outright** — if your function's business logic wants to report "this row is invalid" as *data* rather than a pipeline failure, always return HTTP 200 with a JSON body describing the validation result (as in Step 2 above), not an HTTP error code, or you'll trigger ADF's failure/retry path for what is really just "expected, handleable bad data."

---

## Subtopic 6 — Logic Apps Integration for Approvals/Notifications

### WHAT
**Logic Apps** is Azure's separate, fully declarative workflow-automation service (think: "IFTTT/Zapier for Azure and 400+ SaaS connectors") — commonly wired to ADF for two things ADF itself does poorly: **human-in-the-loop approvals** (send an email/Teams message with Approve/Reject buttons, pause the pipeline until a human responds) and **rich notifications** (Teams, Outlook, SMS, Slack — via pre-built connectors ADF's own Web/Function activities would require you to hand-code).

### WHY
Pure data pipelines frequently need a human checkpoint — "don't load this into the production warehouse until someone signs off on the row-count/data-quality check" — and ADF has no native "wait for human approval" activity. Logic Apps' pre-built **Approval connector** solves this in minutes with zero custom code, which is exactly why this pairing (ADF for data movement, Logic Apps for human/notification touchpoints) is such a common real-world architecture — and a favorite "design a workflow" interview scenario ("how would you add a manual approval gate before a production load?").

### WHERE ELSE
- This "orchestration engine + separate approval/notification workflow tool" split mirrors CI/CD pipelines needing manual approval gates (Azure DevOps environments/approvals, GitHub Actions' `environment` protection rules) — same underlying need, different tool pairing.
- Logic Apps' 400+ connector library (Salesforce, ServiceNow, Twilio, Slack) makes it the natural "glue" whenever a pipeline needs to touch a SaaS product that has no native ADF connector — this reuse-a-broader-connector-ecosystem trick is worth remembering any time you're tempted to hand-code an integration ADF/Function-Apps don't natively support.

### HOW — build it step by step

**Step 1 — Create a Logic App (Consumption plan) with an HTTP trigger.**
Portal → **+ Create a resource** → Logic App → Name: `logic-adf-learning-approval` → Plan type: **Consumption** → Region: same as your other resources → Create.

**Step 2 — Design the workflow.** Open in Logic App Designer → trigger: **"When an HTTP request is received"** → this auto-generates a callable URL once saved. Add these actions after the trigger:
1. **Office 365 Outlook – Send approval email** (or **Approvals – Start and wait for an approval** connector, which gives a structured Approve/Reject UI) → To: your own email → Subject: "ADF Pipeline Approval: Customer Load Batch" → Body: include the row count/details passed in from ADF's trigger body.
2. **Response** action (under "Request") → Body: `{"approved": @{outputs('Start_and_wait_for_an_approval')?['body/outcome']}}` (exact expression path depends on the connector version — the Designer's dynamic-content picker will show you the correct token).

**Step 3 — Copy the generated HTTP POST URL** from the trigger (shown after you save the Logic App at least once).

**Step 4 — Call it from ADF using a Web activity.**
Back in `PL_I5_RestPatterns` (or a new pipeline `PL_I5_ApprovalGate`), add a **Web** activity, `WEB_RequestApproval` → URL: the Logic App's trigger URL → Method: POST → Body:
```json
{ "batchName": "CustomerLoad", "rowCount": "@{activity('LKP_RowCount').output.count}" }
```

**Step 5 — Handle the wait.** Because a human approval can take minutes to days, don't make ADF's Web activity block synchronously waiting on a human (it has that same ~230-second-class timeout ceiling as the Function activity) — instead, use the **asynchronous pattern**: the Logic App immediately returns "202 Accepted + a status-check URL," and ADF polls that status URL inside an **Until** activity loop with a **Wait** activity between polls, checking `@equals(activity('WEB_CheckApprovalStatus').output.status, 'Completed')`.

**Step 6 — Branch on the outcome.** After the Until loop exits, an **If Condition** checks the final approval outcome and routes to either the production-load Copy activity (Approved) or a "notify requester of rejection" step (Rejected) — which itself can be another simple Logic-Apps-triggered-via-Web-activity notification call.

### EDGE CASES & Gotchas
- **Never make ADF synchronously block on a human approval** — this is the single most important design point in this subtopic; a Web activity waiting directly on a multi-hour/multi-day human response will hit its timeout ceiling long before a person actually clicks Approve. The poll-with-Until-and-Wait pattern (Step 5) is the only correct approach for genuinely async, human-timescale waits.
- **The "Until" loop needs a sane max iteration/timeout guard** — an approval that never gets a response (someone's on vacation) should not poll forever; set the Until activity's own timeout, and add an escalation/reminder path (e.g., after N polls with no response, send a reminder notification or escalate to a backup approver) rather than letting the pipeline hang indefinitely, which silently consumes a pipeline-run "slot" and skews your monitoring.
- **Logic Apps Consumption billing is per-action-execution, not per-hour** — extremely cheap at low volumes (fractions of a cent per run for a handful of actions), but a poorly designed poll loop (checking every few seconds for days) can rack up meaningfully more executions than a well-designed one (checking every 15–30 minutes); size your polling interval to the realistic human-response timescale, not the fastest technically possible interval.
- **Logic Apps callback URLs contain a signature/SAS-like token and are a de facto secret** — treat the trigger URL itself as sensitive (store it as a Key Vault secret referenced by the Web activity's URL field via dynamic content, not hardcoded in the pipeline JSON) since anyone with that URL can trigger the workflow.
- **Approval connectors require the approver to have an Azure AD identity within your tenant** (for the native "Approvals" connector) — for approvers outside your tenant (an external partner), you'd typically fall back to a plain email-with-a-secure-link pattern (the link points to a small web endpoint, possibly another Logic App or Function, that records the decision) rather than the native Approvals connector, which is tenant-scoped.

---

## Module I5 Progress Tracker (End of Part 2)

| # | Subtopic | Status |
|---|---|---|
| 1 | Synapse Pipelines vs ADF: overlap and when to use which | ✅ Done |
| 2 | Copy into Synapse dedicated/serverless SQL pool | ✅ Done |
| 3 | Linked service to Synapse Analytics | ✅ Done |
| 4 | REST/HTTP connector patterns for APIs | ✅ Done |
| 5 | Azure Function activity | ✅ Done |
| 6 | Logic Apps integration for approvals/notifications | ✅ Done |
| 7 | Service Bus & Event Grid-triggered pipelines | ⬜ Remaining |
| 8 | Azure SQL / Cosmos DB / Salesforce / SAP connector awareness | ⬜ Remaining |
| 9 | Microsoft Fabric Data Factory awareness & migration path | ⬜ Remaining |

**Resources/artifacts added this part:** `PL_I5_RestPatterns` (Web activity + REST Copy pattern), `LS_REST_JsonPlaceholder`, `DS_REST_Posts`, `func-adf-learning-dev` (Consumption Function App) with `ValidateCustomerRow`, `LS_Func_AdfLearning`, `logic-adf-learning-approval` Logic App, `PL_I5_ApprovalGate` (async poll pattern).

### ➡️ To continue, paste this back to me:

> Continue Module I5, Part 3 of 3 (final part). Already covered: Synapse Pipelines vs ADF, Copy into Synapse dedicated/serverless SQL pool, Linked service to Synapse Analytics, REST/HTTP connector patterns, Azure Function activity, Logic Apps integration for approvals/notifications. Remaining subtopics: Service Bus & Event Grid-triggered pipelines; Azure SQL/Cosmos DB/Salesforce/SAP connector awareness; Microsoft Fabric Data Factory awareness & migration path. Also give me the end-of-module git/export steps, cleanup steps, and the full mastery check.
