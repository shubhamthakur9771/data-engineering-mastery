# Module I9 — CI/CD & Git Integration for ADF (Part 2 of 2)

**Continues from Part 1.** Covers subtopics 6–10, then the full Module I9 Mastery Check.

---

## Subtopic 6 — GitHub Actions Deployment Workflow

### 1. WHAT we are doing
Replicating the entire build (Subtopic 4) + deploy (Subtopic 5) pipeline using **GitHub Actions** instead of Azure DevOps — a YAML workflow file living at `.github/workflows/` in your repo that runs on GitHub's own runners, triggers on pushes/merges to `main`, validates and exports the ARM template, then deploys it to `adf-learning-dev` and `adf-learning-test` using **OIDC federated login** (no stored secrets).

### 2. WHY we are doing it
If your source of truth is already on GitHub (as it is in this module), GitHub Actions removes the need for a second tool (Azure DevOps) entirely — build, PR checks, and deployment all live next to the code, visible in the same GitHub UI your team already uses for pull requests. It's also the dominant real-world choice for teams that are GitHub-native rather than Azure-DevOps-native, and increasingly the default recommendation for new projects because of OIDC's secret-free auth model.

### 3. WHERE ELSE it applies
GitHub Actions deploying ARM/Bicep is identical in shape whether you're deploying an ADF factory, an App Service, a Function App, or a Static Web App — same `azure/login` action, same OIDC federated credential setup, same `az deployment group create` (or `azure/arm-deploy` action) at the end. This is the general "GitHub Actions → Azure" deployment pattern, not something special to Data Factory.

### 4. HOW to build it step by step

**A. Set up OIDC federated credentials (secret-free auth) — one-time Azure Portal setup:**
1. Portal → **Microsoft Entra ID** → **App registrations** → **+ New registration**. Name: `gh-actions-adf-learning`. Leave redirect URI blank. Register.
2. Note the **Application (client) ID** and **Directory (tenant) ID** from the Overview page.
3. On the app registration → **Federated credentials** → **+ Add credential**.
4. **Scenario:** GitHub Actions deploying Azure resources.
5. **Organization:** your GitHub username/org. **Repository:** your learning repo name.
6. **Entity type:** Branch. **Branch name:** `main` (add a second federated credential later scoped to `environment: test` if you want environment-specific trust — recommended for real teams, optional for solo learning).
7. **Name:** `gh-actions-main-branch`. **Add**.
8. Portal → your subscription → **Access control (IAM)** → **+ Add role assignment** → Role: **Contributor** (or narrower — see Edge Cases) → scope to `rg-adf-learning` → assign to the `gh-actions-adf-learning` app registration (search by its name under "User, group, or service principal").
9. In GitHub → repo → **Settings → Secrets and variables → Actions → Variables tab** (not secrets — these aren't secret, OIDC needs no client secret): add `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_SUBSCRIPTION_ID`.

**B. Workflow file** — `.github/workflows/adf-i9-deploy.yml`:
```yaml
name: ADF I9 - Build and Deploy

on:
  push:
    branches: [main]
    paths:
      - 'modules/I9-cicd-git-integration/adf/**'

permissions:
  id-token: write   # required for OIDC login
  contents: read

jobs:
  build:
    runs-on: ubuntu-latest
    defaults:
      run:
        working-directory: modules/I9-cicd-git-integration/adf
    steps:
      - uses: actions/checkout@v4

      - uses: actions/setup-node@v4
        with:
          node-version: '20'

      - run: npm install

      - name: Validate ADF resources
        run: >
          npm run build validate .
          /subscriptions/${{ vars.AZURE_SUBSCRIPTION_ID }}/resourceGroups/rg-adf-learning/providers/Microsoft.DataFactory/factories/adf-learning-dev

      - name: Export ARM template
        run: >
          npm run build export .
          /subscriptions/${{ vars.AZURE_SUBSCRIPTION_ID }}/resourceGroups/rg-adf-learning/providers/Microsoft.DataFactory/factories/adf-learning-dev
          ArmTemplateOutput

      - uses: actions/upload-artifact@v4
        with:
          name: adf-arm-template
          path: modules/I9-cicd-git-integration/adf/ArmTemplateOutput

  deploy-dev:
    needs: build
    runs-on: ubuntu-latest
    environment: dev
    steps:
      - uses: actions/download-artifact@v4
        with:
          name: adf-arm-template
          path: ArmTemplateOutput

      - uses: azure/login@v2
        with:
          client-id: ${{ vars.AZURE_CLIENT_ID }}
          tenant-id: ${{ vars.AZURE_TENANT_ID }}
          subscription-id: ${{ vars.AZURE_SUBSCRIPTION_ID }}

      - name: Deploy to dev
        uses: azure/arm-deploy@v2
        with:
          subscriptionId: ${{ vars.AZURE_SUBSCRIPTION_ID }}
          resourceGroupName: rg-adf-learning
          template: ArmTemplateOutput/ARMTemplateForFactory.json
          parameters: >
            ArmTemplateOutput/ARMTemplateParametersForFactory.json
            factoryName=adf-learning-dev
          deploymentMode: Incremental

  deploy-test:
    needs: deploy-dev
    runs-on: ubuntu-latest
    environment: test    # GitHub Environments can require manual approval here
    steps:
      - uses: actions/download-artifact@v4
        with:
          name: adf-arm-template
          path: ArmTemplateOutput

      - uses: azure/login@v2
        with:
          client-id: ${{ vars.AZURE_CLIENT_ID }}
          tenant-id: ${{ vars.AZURE_TENANT_ID }}
          subscription-id: ${{ vars.AZURE_SUBSCRIPTION_ID }}

      - name: Deploy to test
        uses: azure/arm-deploy@v2
        with:
          subscriptionId: ${{ vars.AZURE_SUBSCRIPTION_ID }}
          resourceGroupName: rg-adf-learning
          template: ArmTemplateOutput/ARMTemplateForFactory.json
          parameters: >
            ArmTemplateOutput/ARMTemplateParametersForFactory.json
            factoryName=adf-learning-test
          deploymentMode: Incremental
```

**C. Add manual-approval gate for `test`:** GitHub → repo → **Settings → Environments → New environment** → name `test` → **Required reviewers** → add yourself. Now `deploy-test` will pause and wait for your approval click in the Actions run UI, mirroring the DevOps Release approval gate from Subtopic 5.

**D. Trigger it:** merge your `feature/I9-cicd-git-integration` PR into `main` → **Actions** tab → watch `build` → `deploy-dev` run automatically → `deploy-test` shows "Waiting" until you approve it.

### 5. EDGE CASES & gotchas
- **`paths:` filtering matters.** Without the `paths:` filter shown above, *any* push to `main` (even an unrelated README change in another module's folder) re-triggers this entire deploy — wasteful and, worse, could redeploy stale ARM output if other jobs raced. Scope triggers tightly per module folder, exactly as shown.
- **`environment: test` requiring approval only works if you actually configured the GitHub Environment with required reviewers** — just writing `environment: test` in YAML without the Settings-side configuration does nothing; it's silently a no-op gate.
- **OIDC federated credential subject must match exactly** — a federated credential scoped to `branch:main` will **fail** to authenticate a workflow run triggered from a different branch or from a `pull_request` event (which uses a different subject, e.g., `pull_request`) — a very common first-time OIDC error (`AADSTS700213` / no matching federated identity record). Add additional federated credentials per trigger type/environment as needed.
- **`azure/arm-deploy@v2` defaults to Incremental mode already**, but always confirm `deploymentMode: Incremental` explicitly in the YAML — don't rely on the action's default silently; explicit is safer and self-documenting.
- **Interviewer angle:** "How would you prevent an accidental push to `main` from deploying straight to production?" — Correct answer: separate `environment:` jobs per stage with required-reviewer gates on the sensitive ones (test/prod), `needs:` chaining to enforce order, and ideally splitting "deploy to prod" into a manually-triggered (`workflow_dispatch`) job rather than an automatic one, even after test succeeds.
- **Cost:** GitHub Actions on a public repo is unlimited free minutes; on a **private** repo, the free tier gives 2,000 minutes/month (Actions on Free plan) — a few runs of this small workflow are negligible.

---

## Subtopic 7 — ARM Template Parameterization (`parameters.json`) Across Dev/Test/Prod

### 1. WHAT we are doing
Controlling **which properties of your factory become parameters** in the exported ARM template (instead of hardcoded values baked in from the dev factory) via an optional file called **`arm-template-parameters-definition.json`**, placed at the ADF Git root folder. This file tells the `@microsoft/azure-data-factory-utilities` exporter (and Publish, which uses the same logic) exactly which JSON paths inside each resource type should become template parameters.

### 2. WHY we are doing it
By default, ADF only auto-parameterizes a small, conservative set of properties (mainly linked-service connection strings/secrets and a few well-known fields). Everything else — folder paths, dataset file names, pipeline timeout values, integration runtime references — gets **hardcoded to dev's values** in the exported ARM template unless you explicitly widen the parameterization. Without this, "deploying to test" actually just re-deploys **dev's configuration** with a different factory name, which defeats the entire purpose of having separate environments (this is exactly the "test pipeline points at dev's storage" bug flagged in Subtopic 5).

### 3. WHERE ELSE it applies
This "template author decides what varies by environment vs. what's baked in" decision is the core design question in **every** infrastructure-as-code system — Terraform variables, Bicep parameters, Helm `values.yaml` per environment, Kubernetes Kustomize overlays. The ADF-specific mechanism (a JSON file defining parameterization rules by resource-type + JSON-path) is unusual in its exact syntax, but the underlying judgment call — "environment-specific vs. universal" — is identical everywhere.

### 4. HOW to build it step by step

1. In your repo, at the ADF Git root folder (`modules/I9-cicd-git-integration/adf/`), create `arm-template-parameters-definition.json`. Start from Microsoft's documented default template (this is the exact baseline ADF uses if you don't override it) and then **extend** it — do not replace it wholesale, or you'll lose the default secret-handling behavior:

```json
{
  "Microsoft.DataFactory/factories/pipelines": [
    { "path": "properties.activities[*].typeProperties.waitTimeInSeconds", "value": "int" }
  ],
  "Microsoft.DataFactory/factories/datasets": [
    { "path": "properties.typeProperties.folderPath", "value": "string" },
    { "path": "properties.typeProperties.fileName", "value": "string" }
  ],
  "Microsoft.DataFactory/factories/linkedServices": [
    {
      "path": "properties.typeProperties.connectionString",
      "value": "securestring"
    }
  ]
}
```
(This is illustrative — production teams typically extend from Microsoft's full documented default, which already covers most secret/connection fields; you're layering *additional* paths, like our dataset `folderPath`, on top.)

2. Re-run the export (`npm run build export ...` from Subtopic 4, or click Publish in Studio). Open the newly generated `ARMTemplateParametersForFactory.json` — you should now see `DS_I9_OrdersCsv_Source_properties_typeProperties_folderPath` (or similar auto-generated parameter name) as an actual top-level parameter, where before it was hardcoded inside the dataset resource's `properties` block.

3. Create **per-environment parameter override files** — this is the actual "parameters.json across dev/test/prod" the subtopic name refers to:
   - `params/dev.parameters.json`
   - `params/test.parameters.json`
   
   Each is a small JSON overriding just the environment-specific values, e.g. `params/test.parameters.json`:
```json
{
  "$schema": "https://schema.management.azure.com/schemas/2015-01-01/deploymentParameters.json#",
  "contentVersion": "1.0.0.0",
  "parameters": {
    "factoryName": { "value": "adf-learning-test" },
    "DS_I9_OrdersCsv_Source_properties_typeProperties_folderPath": { "value": "raw/I9-cicd-git-integration-test" }
  }
}
```
4. Reference this file instead of the auto-generated `ARMTemplateParametersForFactory.json` in your deploy step (Subtopic 5's ARM Template Deployment task, or Subtopic 6's `azure/arm-deploy` step) via a parameter **overlay** — Azure's ARM deployment tasks accept multiple `-TemplateParameterFile`/`parameters:` inputs and later ones override earlier ones, so you typically pass the exported file *first* (base) then your `test.parameters.json` *second* (overrides) in the same deployment call.

### 5. EDGE CASES & gotchas
- **Widening parameterization too aggressively makes ARM templates unreadable and every deploy fragile** (every tiny property becomes a parameter you must remember to supply) — the discipline is to parameterize *only* what genuinely differs by environment (storage paths, connection endpoints, trigger schedules/enabled-state, integration runtime names), not everything.
- **Triggers are a classic parameterization trap:** by default, exported ARM templates set all triggers to their **current enabled/disabled state** — meaning if a trigger happens to be running (started) in dev, deploying "as-is" to test could unintentionally activate a live schedule in test too. Best practice: parameterize trigger `runtimeState` and default it to **`Stopped`** for non-dev environments, requiring an explicit separate step to start triggers post-deploy.
- **Secrets should never appear as plain-value parameters** — anything using `Microsoft.KeyVault/vaults` references (Key Vault-backed linked services) should stay parameterized as `securestring` referencing Key Vault, never hardcoded or passed as plain-text pipeline variables — this is both a security requirement and frequently an explicit interview question.
- **Interviewer angle:** "Your test environment pipeline started overwriting dev's storage container. What went wrong?" — Correct diagnostic path: check whether the relevant dataset/linked-service property was actually parameterized before deployment, and whether the environment-specific parameter file was correctly passed as an override during the test deployment step.
- No new cost here — this is pure template/config engineering.

---

## Subtopic 8 — Global Parameters for Environment Config

### 1. WHAT we are doing
Using ADF's **Global Parameters** feature (Manage hub → Global parameters) — factory-wide, named key/value pairs referenceable from any pipeline via `pipeline().globalParameters.<name>` — as a cleaner alternative/complement to raw ARM-parameter overrides for values every pipeline in the factory needs (e.g., an environment name tag, a base storage path, a retry-count default).

### 2. WHY we are doing it
Subtopic 7's ARM parameterization approach works, but scales poorly when many *pipelines* need to reference the same environment-specific value repeatedly (you'd otherwise have to parameterize the same literal value inside every pipeline/dataset that needs it). Global Parameters give you **one named value, defined once at the factory level**, that any pipeline expression can reference — and, critically, **Global Parameters are themselves automatically included as ARM template parameters on export**, so the dev/test/prod override mechanism from Subtopic 7 applies to them too, but you only maintain the value in one place conceptually (the Global Parameters list) rather than scattered across every dataset/pipeline JSON.

### 3. WHERE ELSE it applies
Conceptually identical to **environment variables in application code**, **Terraform `variables.tf` + `.tfvars` per environment**, or **Databricks job-level base parameters**. "One indirection point for environment-varying config, referenced everywhere via a name instead of a literal" is a universal software-engineering pattern; ADF Global Parameters is just the Data-Factory-flavored implementation of it.

### 4. HOW to build it step by step
1. ADF Studio → **Manage** hub → **Global parameters** (under "Author" section header in some UI versions, or directly under Manage — current UI places it in Manage → Author section as **Global parameters**).
2. **+ New**.
3. **Name:** `EnvironmentName`. **Type:** String. **Default value:** `dev`.
4. **+ New** again. **Name:** `RawContainerPath`. **Type:** String. **Default value:** `raw/I9-cicd-git-integration`.
5. Save (this is a Studio-level save; in Git mode this commits to your feature/collaboration branch like any other factory change — Global Parameters are stored as part of the `factory/<factoryName>.json` file).
6. In `PL_I9_CopyOrders`, edit the source dataset's dynamic folder path expression to use:
   ```
   @concat(pipeline().globalParameters.RawContainerPath, '/orders_sample.csv')
   ```
   instead of a hardcoded string — now the pipeline's actual source path is driven by the global parameter.
7. Publish (or run through your CI/CD from Subtopics 4–6) — the exported ARM template now includes `EnvironmentName` and `RawContainerPath` as top-level ARM parameters automatically (no entry needed in `arm-template-parameters-definition.json` for these — Global Parameters get this treatment natively).
8. In your `test.parameters.json` override file (Subtopic 7), add:
```json
"RawContainerPath": { "value": "raw/I9-cicd-git-integration-test" },
"EnvironmentName": { "value": "test" }
```
9. Deploy to test — `adf-learning-test`'s copy of `PL_I9_CopyOrders` now resolves its source path from test's own global parameter value, no code (pipeline JSON) difference between environments at all — only the parameter value differs.

### 5. EDGE CASES & gotchas
- **Global Parameters are factory-wide, not pipeline-scoped** — every pipeline in the factory can read every global parameter; there's no built-in visibility scoping. In a factory with many teams/pipelines, this becomes a shared namespace that needs naming discipline (prefixing by team/domain) to avoid collisions or confusion about "who owns this value."
- **Global Parameters do NOT support secrets/Key Vault references directly as their value** — for secret environment config, you still need a Key-Vault-backed linked service, not a Global Parameter (Global Parameters are plain string/int/bool/array/object, stored in clear JSON).
- **Forgetting to override a Global Parameter for a new environment silently deploys the *default value*** (usually dev's) rather than failing loudly — always explicitly list every Global Parameter you've defined in each environment's parameter override file, even if the value happens to be the same, so it's an intentional, auditable decision rather than an accidental default fallthrough.
- **Interviewer angle:** "When would you use a Global Parameter vs. a plain ARM template parameter override on a specific dataset property?" — Correct answer: Global Parameters when the value is conceptually **factory-wide and reused across many pipelines**; direct ARM parameterization of a specific resource property when it's **narrowly scoped to one dataset/linked service** and not something pipeline logic needs to reference dynamically at runtime.
- No new billable resource; still pure configuration.

---

## Subtopic 9 — Automated Testing of Pipelines Pre-Deployment

### 1. WHAT we are doing
Adding an actual **execution-based test step** to your CI workflow — beyond the *structural* validation from Subtopic 4 (which only checks "is this valid ADF JSON," not "does this pipeline actually produce correct output") — that triggers a real run of `PL_I9_CopyOrders` against a **dedicated test dataset** after deployment to `adf-learning-dev`, then asserts the output is correct before allowing promotion to `adf-learning-test`.

### 2. WHY we are doing it
Structural/ARM validation catches "this JSON is malformed" or "this references a linked service that doesn't exist" — it does **not** catch "this pipeline runs successfully but produces the wrong row count" or "this copy activity silently drops a column due to a schema-mapping mistake." Real production incidents are dominated by the *second* category, not the first — so any CI/CD maturity discussion beyond the basics has to include some form of **functional test**, not just structural validation. This is the difference between "my ARM template deploys" and "my pipeline is actually correct."

### 3. WHERE ELSE it applies
This is the ADF-flavored version of **integration testing** in general software engineering — same idea as running a suite of API tests against a freshly-deployed service before promoting it further. In the broader data engineering world, this maps to **dbt tests** (`dbt test` asserting row counts/uniqueness/not-null after a `dbt run`), **Great Expectations** suites, or Databricks job-level assertions run as a notebook task after a pipeline completes.

### 4. HOW to build it step by step

**A. Add a Web/PowerShell test step to your CI workflow (extending either the Subtopic 5 Release pipeline or Subtopic 6 GitHub Actions workflow) that:**
1. Triggers `PL_I9_CopyOrders` via the **ADF REST API / Az CLI**, after the dev deployment step:
```bash
az datafactory pipeline create-run \
  --factory-name adf-learning-dev \
  --resource-group rg-adf-learning \
  --name PL_I9_CopyOrders \
  --query runId -o tsv > runid.txt
```
2. Polls for completion:
```bash
RUN_ID=$(cat runid.txt)
STATUS="InProgress"
while [ "$STATUS" == "InProgress" ] || [ "$STATUS" == "Queued" ]; do
  sleep 10
  STATUS=$(az datafactory pipeline-run show \
    --factory-name adf-learning-dev \
    --resource-group rg-adf-learning \
    --run-id $RUN_ID \
    --query status -o tsv)
  echo "Status: $STATUS"
done
if [ "$STATUS" != "Succeeded" ]; then
  echo "Pipeline run failed with status $STATUS"
  exit 1
fi
```
3. **Asserts the output** — the actual "test" — by checking the sink file landed with the expected row count using Az CLI storage commands:
```bash
ROW_COUNT=$(az storage blob download \
  --account-name stadflearningdev \
  --container-name processed \
  --name I9-cicd-git-integration/orders_sample.csv \
  --auth-mode login \
  -f - 2>/dev/null | wc -l)
if [ "$ROW_COUNT" -ne 6 ]; then   # 5 data rows + header
  echo "Row count mismatch: expected 6, got $ROW_COUNT"
  exit 1
fi
echo "Test passed: row count matches."
```
4. Only if this whole step **exits 0** does the workflow's `needs:`-chained `deploy-test` job proceed — a failing assertion blocks promotion automatically, no human judgment call required for this basic check.

**B. In Azure DevOps Release pipelines,** the equivalent is an **Azure CLI task** (or **Azure PowerShell task**) added as an extra step at the end of the `Deploy-Dev` stage, using the same commands above, with the stage marked to fail if the script exits non-zero (default behavior for CLI tasks).

### 5. EDGE CASES & gotchas
- **Running real pipeline executions in CI costs real (if tiny) money and takes real time** — every PR/merge that triggers this now waits on an actual Copy Data activity run plus polling overhead (tens of seconds to minutes). For larger pipelines, teams often reserve full functional testing for merges to `main` only (not every PR commit), running only structural validation (Subtopic 4) on every PR push, to keep fast feedback loops fast.
- **Test data determinism matters** — your test asserts an exact row count of `6`; if the source `orders_sample.csv` ever changes without updating this assertion, the test breaks for the wrong reason (test rot). Production-grade testing uses either a fully static, version-controlled test fixture (what we did here) or schema/range-based assertions (e.g., "row count > 0 AND all Amount values are numeric") rather than brittle exact-match numbers when the data itself might evolve.
- **This tests the *dev* deployment, not test/prod** — by design; you never want to run "test" executions against a production factory as part of a CI gate. The pattern is: test functionally in dev (cheap, safe, throwaway data) → only promote the **artifact**, already proven, to test/prod, and rely on separate, lighter-weight smoke checks (e.g., "trigger exists and is enabled," not full data validation) after prod deployment.
- **Interviewer angle:** "Structural ARM validation passed but the pipeline broke in production — what's missing from the CI/CD process?" — Correct answer: a functional/execution-based test step (exactly this subtopic) — structural validation alone only proves deployability, never correctness.
- **Cost:** genuinely trivial for a 5-row CSV Copy Data run (well under a cent), but flag to a real team that functional testing cost scales with pipeline complexity/data volume — worth monitoring at scale.

---

## Subtopic 10 — Rollback Strategy for Failed Deployments

### 1. WHAT we are doing
Defining what happens when a deployment to `adf-learning-test` (or prod) **fails partway through**, or succeeds but is later found to be broken — i.e., how you get back to the last-known-good factory state without manual, error-prone rebuilding.

### 2. WHY we are doing it
CI/CD pipelines eventually fail — a bad ARM template, a transient Azure outage mid-deployment, or (worse) a deployment that succeeds technically but breaks pipeline logic that your automated tests (Subtopic 9) didn't catch. Without a deliberate rollback strategy, "fix forward under pressure while a live pipeline is broken" is the default fallback, which is exactly the high-stress, error-prone situation CI/CD discipline is supposed to prevent.

### 3. WHERE ELSE it applies
Rollback strategy design is universal to deployed software: blue/green deployments, canary releases, and "redeploy last-known-good artifact" patterns all show up identically for App Services, container deployments (Kubernetes rollout undo), and database migration tooling (down-migrations). ADF's specific constraint — no built-in "undo deployment" button — makes the artifact-versioning discipline *more* important here than in platforms with native rollback support.

### 4. HOW to build it step by step (the actual mechanics of an ADF rollback)

**ADF has no native "rollback" button** — Azure Resource Manager deployments to a Data Factory aren't reversible via an "undo" API call the way, say, a Kubernetes rollout is. Your rollback strategy is therefore: **redeploy the previous known-good ARM template artifact.**

1. **Ensure every CI build keeps its artifacts, tagged by commit SHA / build number** — this already happens automatically with `PublishPipelineArtifact@1` (Azure Pipelines, retained per your project's artifact retention policy, default 30 days) or `actions/upload-artifact@v4` (GitHub Actions, default 90-day retention) — the point is you must be able to **find and re-download an older successful build's ARM template**, not just the latest one.
2. **Manual rollback procedure (Azure DevOps):** Pipelines → Releases → find the last release whose `Deploy-Test` (or `Deploy-Prod`) stage shows **Succeeded** *before* the broken one → open that release → **... menu → Redeploy** → select the target stage again. This re-runs the exact same artifact (same ARM template + parameters) that was known-good, without rebuilding from source.
3. **Manual rollback procedure (GitHub Actions):** Actions tab → find the last successful workflow run → **Re-run all jobs** does **not** help here if `main` has since moved forward (it would rebuild from current `main`, not redeploy the old artifact). Instead: `git revert` the bad commit(s) on `main` (or `git reset`/force-push in a controlled, agreed-upon way for a learning repo) to restore `main` to the last-good state, which re-triggers the workflow to rebuild+redeploy from that state. Alternatively, manually download the old build's ARM artifact from a prior successful run (Actions → that run → Artifacts section) and deploy it directly via `az deployment group create` as an emergency manual step.
4. **Tag known-good releases in Git** for fast identification: after every successful prod deployment (once you extend this pattern to a prod stage), `git tag deploy-prod-2026-09-09 && git push --tags` — gives you a fast, unambiguous pointer to "what was live before this incident," independent of hunting through CI run history.
5. **Practice it once, deliberately, for this module:** intentionally break `PL_I9_CopyOrders` (e.g., point its source at a nonexistent file), push through the pipeline, watch it deploy "successfully" (ARM deployment succeeds even though the *pipeline logic* is now wrong — this is exactly the Subtopic-9 gap), then perform a manual redeploy of the prior good artifact and confirm the pipeline is restored.

### 5. EDGE CASES & gotchas
- **"ARM deployment succeeded" and "pipeline is correct" are different facts** — rollback triggers should be informed by *both* deployment failures AND failed post-deploy functional tests (Subtopic 9), not deployment status alone; a deployment can succeed while shipping broken logic.
- **Incremental deployment mode (Subtopic 5) means rollback = redeploy-old-template, not "undo"** — because Incremental mode only adds/updates resources matching the template, redeploying an older template will correctly revert changed resources back to their old definitions, but it will **not** automatically delete resources that were newly *added* in the broken deployment and don't exist in the older template (Incremental mode never deletes). If the broken deployment added a whole new pipeline/dataset, a "rollback" redeploy leaves that orphaned new resource in place — cleaning up added-then-abandoned resources is a manual, deliberate step, not automatic.
- **Artifact retention windows are finite** (30 days DevOps default, 90 days GitHub Actions default) — for anything you might need to roll back to months later, don't rely on CI artifact retention alone; the Git tag approach (step 4) plus the fact that the ARM template can always be **regenerated from any historical commit on `main`** (checkout that commit, re-run the Subtopic 4 build locally) is your real long-term safety net.
- **Database/data-level changes are not covered by ADF rollback at all** — rolling back the *pipeline definition* does nothing to undo data already written by a bad pipeline run; that requires separate data-versioning/idempotency design (e.g., overwrite-not-append sinks, partition-level reprocessing) which is a data-modeling concern, not a CI/CD one — worth explicitly distinguishing in an interview answer.
- **Interviewer angle:** "A bad ADF deployment just went to production. Walk me through your first five minutes." — Strong answer sequence: (1) confirm via functional/smoke test whether the pipeline is actually broken vs. just deployed-but-untested, (2) identify the last known-good build artifact (tag/CI history), (3) redeploy that artifact via Incremental mode to the affected factory, (4) manually assess/clean up any resources added by the bad deployment that Incremental mode won't auto-remove, (5) only then investigate root cause on a branch — restore service first, diagnose second.
- No new billable resource; rollback itself is a redeploy of an already-generated artifact (same cost profile as any deployment).

---

## Git / GitHub Workflow — Module End

**Export/commit checklist:**
- [ ] `modules/I9-cicd-git-integration/adf/` — factory JSON (already committed continuously as you worked in Git mode)
- [ ] `modules/I9-cicd-git-integration/adf/package.json`, `arm-template-parameters-definition.json`
- [ ] `modules/I9-cicd-git-integration/params/dev.parameters.json`, `test.parameters.json`
- [ ] `modules/I9-cicd-git-integration/devops/azure-pipelines-build.yml` (if you did the DevOps path)
- [ ] `.github/workflows/adf-i9-deploy.yml` (if you did the GitHub Actions path)
- [ ] `modules/I9-cicd-git-integration/README.md` — short write-up: which path you exercised (DevOps Releases and/or GitHub Actions), screenshots of a successful multi-stage run, and the intentional-break/rollback exercise from Subtopic 10.

**Commands:**
```bash
git add modules/I9-cicd-git-integration .github/workflows/adf-i9-deploy.yml
git commit -m "I9: CI/CD and Git integration for ADF — build/validate/deploy dev+test, global params, rollback drill"
git push origin feature/I9-cicd-git-integration
```
Open a PR (`feature/I9-cicd-git-integration` → `main`), review your own diff one more time, merge.

---

## Cost Control — End of Module Cleanup

| Resource | Action | Command / Steps |
|---|---|---|
| `PL_I9_CopyOrders` triggers | Ensure disabled (they should be manual-trigger only from this module — confirm no schedule trigger was left enabled) | ADF Studio → Manage → Triggers → confirm state = Stopped |
| `adf-learning-test` factory | Keep or delete — **your call.** Keeping it costs nothing while idle (no compute tier for ADF); delete only if you want a clean slate for the next module. | `az datafactory delete --resource-group rg-adf-learning --factory-name adf-learning-test --yes` |
| Test/processed blobs from this module | Optional cleanup to save trivial storage cost | Delete `raw/I9-cicd-git-integration*` and `processed/I9-cicd-git-integration*` folders from `stadflearningdev` via Storage Browser |
| Azure DevOps Release pipeline / GitHub Actions workflow | No action needed — no idle cost | — |
| App registration `gh-actions-adf-learning` | Keep — you'll likely reuse OIDC federated auth in later modules (I10, capstone E1) | — |

**Nothing in this module accrues meaningful ongoing cost if left as-is** — the only real spend was the handful of pipeline-run seconds during Subtopic 9's functional tests, which is effectively free at this data volume.

---

# Module I9 — Mastery Check

## Recap: All 10 Subtopics Covered
1. ✅ Git integration setup (Azure DevOps Git vs GitHub) — connected `adf-learning-dev` to a repo, understood the auth/App-installation gotchas for private repos.
2. ✅ Collaboration branch vs feature branches — built `PL_I9_CopyOrders` on a feature branch, merged via PR into `main`.
3. ✅ Publish branch (`adf_publish`) & ARM template generation — clicked Publish, inspected the generated ARM template + parameters file, understood Publish deploys only to the connected (dev) factory.
4. ✅ Azure Data Factory Utilities (npm package) build validation — ran `validate` and `export` locally and in CI, understood Node version sensitivity and the staging-linked-service circular-dependency bug.
5. ✅ Azure DevOps Release pipelines for multi-environment deployment — built a two-stage Release (Deploy-Dev → Deploy-Test) with an approval gate, using Incremental deployment mode.
6. ✅ GitHub Actions deployment workflow — built an equivalent multi-job workflow using OIDC federated login and GitHub Environments for approval gating.
7. ✅ ARM template parameterization (`parameters.json`) across dev/test/prod — extended `arm-template-parameters-definition.json`, created per-environment override files.
8. ✅ Global parameters for environment config — defined `EnvironmentName`/`RawContainerPath`, referenced them from pipeline expressions, overrode them per environment.
9. ✅ Automated testing of pipelines pre-deployment — added a post-deploy execution + assertion step gating promotion to test.
10. ✅ Rollback strategy for failed deployments — practiced an intentional break-and-rollback drill, understood Incremental mode's "won't auto-delete added resources" limitation.

## 15 Unseen Scenario-Based Practice Questions
*(No answers shown — self-check against the material above once you've attempted each.)*

1. A teammate says "I clicked Publish in dev and now prod is broken." What's factually wrong with their causal claim, and what do you ask them to check instead?
2. You open ADF Studio, and the Publish button is greyed out even though you're sure you made changes. List two different root causes that would each produce this symptom.
3. Your GitHub Actions workflow's `deploy-test` job fails with an OIDC "no matching federated identity record" error, but `deploy-dev` (identical login step) succeeded seconds earlier in the same run. What's the most likely misconfiguration?
4. Explain, in your own words, why `adf_publish` should never be hand-edited, using a concrete example of what would happen if you did edit it and then clicked Publish again from `main`.
5. A new dataset was added to the factory but its `folderPath` still shows dev's path after deployment to test, even though you added an entry for it in `arm-template-parameters-definition.json`. Name two possible reasons the parameterization didn't take effect.
6. Why is Incremental deployment mode considered mandatory for ADF deployments, and describe a concrete scenario where Complete mode would cause data loss unrelated to Data Factory at all.
7. Your functional test (Subtopic 9) checks row count only. Describe a data-correctness bug it would completely fail to catch, and what kind of assertion would catch it instead.
8. A trigger that's supposed to be `Stopped` in test ends up `Started` after deployment, and a real (unwanted) pipeline run fires. Trace this back to which subtopic's guidance was skipped.
9. What's the practical difference between a Global Parameter and an ARM-template-parameterized dataset property, and give one scenario where you'd clearly prefer each.
10. Someone proposes triggering GitHub Actions deployments directly on `git push` to any branch, not just `main`. Explain the risk and how the collaboration-branch discipline (Subtopic 2) is supposed to prevent it.
11. You need to roll back a bad deployment from three weeks ago, but your CI artifact retention window has already expired. What's your fallback recovery path?
12. A deployment to `adf-learning-test` reports "Succeeded" in the Release pipeline, but the factory's pipeline still behaves like the old version when you manually trigger it. List two things you'd check.
13. Explain why service connections / federated credentials scoped at the subscription level are considered a security smell, even for a small team, and what the better-scoped alternative looks like.
14. Your ARM template deployment fails at `Deploy-Test` because a linked service's Key Vault reference doesn't have access policy granted to `adf-learning-test`'s managed identity. Which subtopic's setup was incomplete, and what's the fix?
15. Design (in words, no need to write YAML) a three-stage pipeline — Dev → Test → Prod — that adds a Prod stage to everything built in this module, including where you'd add a stricter functional test and a manual approval gate, and why Prod's approval should differ from Test's.

## Practice Target Artifact
Build and demonstrate **one full, working CI/CD pipeline**: Git-integrated `adf-learning-dev` → feature branch → PR-merged to `main` → automated build (npm validate + export) → automated deploy to `adf-learning-dev` → gated promotion to `adf-learning-test`, using **either** Azure DevOps Release pipelines **or** GitHub Actions end-to-end (not necessarily both, though Part 2 walked through both so you can compare). Prove it with: a successful CI run screenshot/log, the two factories showing matching (parameter-appropriate) pipeline content, and a completed rollback drill (Subtopic 10) showing you intentionally broke and then recovered a deployment.

## "You Are Ready for the Next Module If..." Checklist
- [ ] You can explain, without looking anything up, the difference between the collaboration branch, a feature branch, and the publish branch — including what kind of content lives in each.
- [ ] You can explain why Publish only affects the Git-connected factory, and how changes actually reach test/prod instead.
- [ ] You've run the `@microsoft/azure-data-factory-utilities` npm package both locally and inside a CI job, and can explain what `validate` checks that a human eyeballing the pipeline canvas wouldn't necessarily catch.
- [ ] You've built at least one working multi-stage deployment (DevOps Release **or** GitHub Actions) with an approval gate between stages.
- [ ] You can point to a specific property in your ARM template that is parameterized *because* you configured it, not because ADF parameterized it by default — and explain why it needed to be.
- [ ] You've used a Global Parameter in an actual pipeline expression and can explain when you'd reach for one over direct ARM parameterization.
- [ ] You've added at least one functional (execution-based) test step and can explain what gap it closes versus structural validation alone.
- [ ] You've deliberately broken a deployment and manually rolled it back, and can explain the Incremental-mode "won't auto-delete" limitation from firsthand experience, not just from reading about it.
- [ ] You're comfortable explaining this entire module's flow out loud, end-to-end, in under two minutes, the way you'd answer an interview system-design question about ADF CI/CD.
