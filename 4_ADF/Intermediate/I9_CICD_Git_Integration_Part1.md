# Module I9 — CI/CD & Git Integration for ADF (Part 1 of 2)

**Purpose:** Deploy pipelines the way a team does: reviewed, versioned, promoted across environments.

**Practice Target:** 1 full CI/CD pipeline (Git → ARM template → DevOps/GitHub Actions → dev/test deploy).

**Part 1 covers subtopics 1–5:**
1. Git integration setup (Azure DevOps Git vs GitHub)
2. Collaboration branch vs feature branches
3. Publish branch (`adf_publish`) & ARM template generation
4. Azure Data Factory Utilities (npm package) build validation
5. Azure DevOps Release pipelines for multi-environment deployment

Part 2 covers subtopics 6–10 (GitHub Actions workflow, ARM parameterization, global parameters, automated testing, rollback strategy) plus the full Mastery Check.

> **Currency note:** ADF's Git/CI-CD surface has been mostly stable since 2021, but Microsoft has made small changes recently (e.g., the npm package `@microsoft/azure-data-factory-utilities` is now at major version `1.x`, not the old `0.1.x`; a "Default staging linked service" factory setting can now break ARM export with a circular-dependency bug if enabled). I verified the steps below against current Microsoft Learn docs and the current npm package page as of today, and I've flagged version-specific details inline.

---

## 0. New Azure Resources Needed for This Module

This module is **not** primarily about data resources — it's about the control plane around your factory. You need:

| Resource | Needed? | Cost | Notes |
|---|---|---|---|
| `adf-learning-dev` (existing) | Already provisioned | Free (control plane) | You'll re-enable Git mode on it if it's currently in "Live mode" (no Git). |
| GitHub repo **or** Azure DevOps project | One of the two, your choice | Free (GitHub free tier / Azure DevOps free tier: 1 free parallel job, 1800 min/month) | Subtopics ask you to understand *both* DevOps Git and GitHub, but you only need to **provision** one to do the hands-on practice. I recommend **GitHub**, since GitHub Actions is also free and you already likely have a GitHub account from earlier modules. |
| A second ADF instance, `adf-learning-test` | Yes, for this module only | Free control-plane cost; **billable only if pipelines run and move data** | You need a real second factory to prove "deploy same factory to dev **and** test" from I9's "What I Must Be Able To Do." Lowest-cost tier: Data Factory has only one SKU (V2) — there is no "basic" tier to choose; cost is driven by activity runs/pipeline runs, not by the factory itself existing. |
| Azure DevOps organization (only if you pick DevOps over GitHub) | Optional | Free tier (5 free users, 1 free Microsoft-hosted CI/CD job with 1,800 min/month) | Skip if you're doing the GitHub path. |
| App registration / Service Principal for deployment auth | Yes | Free | Used by both the DevOps Release pipeline (via an Azure Resource Manager **Service Connection**) and by GitHub Actions (via **OIDC federated credential**, no secrets needed). |

**Portal steps — create `adf-learning-test`:**
1. Azure Portal → search bar → type **Data factories** → **+ Create**.
2. **Subscription:** your free/trial subscription.
3. **Resource group:** `rg-adf-learning` (reuse existing).
4. **Name:** `adf-learning-test` (must be globally unique; append your initials/digits if taken, e.g. `adf-learning-test-sk01`).
5. **Region:** same region as `adf-learning-dev` (keeps latency and billing consistent).
6. **Version:** V2 (only option).
7. Enable **Git configuration** during creation? — **No, leave it "Configure Git later."** You will import into it via ARM template deployment, not by connecting it directly to your repo. Only the **dev** factory should ever be Git-connected in the standard pattern; test/prod factories are deployment *targets*, not authoring surfaces.
8. Review + Create.

You do **not** need Databricks, SQL DB, or any storage-tier changes for this module — I9 is pure control-plane/DevOps.

---

## Git / GitHub Workflow — Module Start

**Branch to create for this module:**
```bash
git checkout main
git pull origin main
git checkout -b feature/I9-cicd-git-integration
```

**If resources were deleted since the last module** (e.g., you paused/deleted Databricks clusters or dropped test containers after I8), nothing needs to be *recreated* for I9 itself — I9 doesn't depend on Databricks or prior storage state. If your `adf-learning-dev` factory itself was fully deleted (not just paused — ADF has no "pause," see Cost Control below), restore it from your last exported ARM template:
```bash
az deployment group create \
  --resource-group rg-adf-learning \
  --template-file modules/I8-<slug>/ArmTemplate/ARMTemplateForFactory.json \
  --parameters modules/I8-<slug>/ArmTemplate/ARMTemplateParametersForFactory.json
```
(Adjust the path to wherever your last module exported its ARM template, per the "Git/GitHub Workflow — Module End" convention from earlier modules.)

---

## Dataset for This Module

**Option (a) — small inline sample dataset**, because I9 is about the *deployment pipeline*, not about interesting data. We just need *something* to move so that publish/ARM export/deploy has a real pipeline to act on.

`orders_sample.csv` (save this to your machine, then upload to `raw/I9-cicd-git-integration/orders_sample.csv` in `stadflearningdev`):
```csv
OrderID,CustomerName,OrderDate,Amount,Region
1001,Aditi Rao,2026-01-05,2450.00,South
1002,Brian Cole,2026-01-06,1120.50,North
1003,Chen Wei,2026-01-06,980.00,East
1004,Divya Menon,2026-01-07,3200.75,South
1005,Erik Nilsson,2026-01-08,540.20,West
```

**Why this dataset:** it's tiny (fast to iterate on while you're debugging YAML pipelines, which you will be), has an obvious "does it still look right after deployment" check, and reuses the same Copy Data pattern you already know from earlier modules — so this module's cognitive load stays on CI/CD mechanics, not on new data-shape problems.

**Upload path:** Storage account `stadflearningdev` → container `raw` → create folder `I9-cicd-git-integration` → upload `orders_sample.csv`.

**The demo pipeline you'll build (`PL_I9_CopyOrders`):** a single Copy Data activity, `DS_I9_OrdersCsv_Source` (raw csv) → `DS_I9_OrdersCsv_Sink` (a `processed/I9-cicd-git-integration/` folder). This is intentionally trivial — the entire point of I9 is what happens to this pipeline *after* you build it (source control → validate → package → deploy), not the pipeline logic itself.

---

## Subtopic 1 — Git Integration Setup (Azure DevOps Git vs GitHub)

### 1. WHAT we are doing
Connecting your ADF Studio's **authoring canvas** to a Git repository so that every pipeline, dataset, linked service, data flow, and trigger you build is saved as **JSON files in a folder structure inside a repo**, instead of being saved directly into the live factory. ADF supports exactly two Git providers natively: **Azure DevOps Git** (Azure Repos) and **GitHub** (including GitHub Enterprise). There's no third-party Git support (no GitLab, Bitbucket) built into the Git integration UI — those require manual/API-based workarounds.

### 2. WHY we are doing it
Without Git integration, every save button click in ADF Studio ("Live mode") **immediately writes to the live, running factory** — there's no draft state, no code review, no diff, no rollback, and if two engineers edit the same pipeline, the second save silently overwrites the first (last-write-wins, no merge). Git mode turns ADF into a normal software project: changes live in a branch, get reviewed via pull request, and only reach the live factory through an explicit **Publish** action (or, in the recommended pattern, through a deployment pipeline entirely — see Subtopic 3). This is the single biggest maturity jump between "a person clicking around in ADF" and "a team running ADF like software."

### 3. WHERE ELSE it applies
- **Azure Synapse Analytics** pipelines use the identical Git-integration model (same "Manage → Git configuration" UX, same publish-branch concept) because Synapse Pipelines are the same underlying engine as ADF.
- **Microsoft Fabric Data Factory** (the SaaS successor to ADF) also has Git integration, but it uses **workspace-level Git integration** tied to Fabric items generally (notebooks, semantic models, pipelines together), not an ADF-specific publish-branch/ARM flow — conceptually related but mechanically different.
- The "collaboration branch → PR → publish branch → ARM artifact → environment promotion" pattern you're learning here is the *general* Azure PaaS CI/CD pattern; you'll see near-identical mechanics for **Logic Apps** (Standard) and **API Management** policy deployments.
- Any regulated environment (banking, healthcare) mandates something functionally equivalent to this Git-gate — it's often literally an audit/compliance requirement, not just a nice-to-have.

### 4. HOW to build it step by step (Azure Portal / ADF Studio)

**Path A — GitHub (recommended for this module):**
1. In `adf-learning-dev`, open **ADF Studio** (`https://adf.azure.com`) → left rail → **Manage** icon (toolbox icon) → **Source control** section → **Git configuration**.
2. Click **Configure**.
3. **Repository type:** select **GitHub**.
4. **GitHub Account:** click **Continue**, sign in / authorize the "Azure Data Factory" GitHub App if not already authorized. For a personal repo you own, you authenticate directly; for an org-owned private repo, an **org admin** must approve the Azure Data Factory GitHub App under **GitHub → Organization Settings → Third-party Access → OAuth App Policy / Installed GitHub Apps**.
5. **GitHub repository owner:** your GitHub username or org name.
6. **Repository name:** select your existing learning repo (the one you've been using since Module A1) from the dropdown. If it doesn't appear and it's private, the App wasn't granted access to that specific repo — fix via **GitHub → Settings → Applications → Azure Data Factory → Configure → Repository access**.
7. **Collaboration branch:** `main`.
8. **Root folder:** `/modules/I9-cicd-git-integration/adf` — **do not** point this at your repo root if your repo also holds notebooks, ARM exports from other modules, README files, etc. Root folder is where ADF will read/write **only** its own `pipeline/`, `dataset/`, `linkedService/`, `dataflow/`, `trigger/`, `factory/` sub-folders — keeping it module-scoped keeps your CI/CD YAML paths clean later.
9. **Import existing resources into repository:** check this box (you likely have prior factory content from earlier modules sitting live).
10. **Publish branch:** leave the default, `adf_publish` (Subtopic 3 explains this).
11. Click **Apply**.

**Path B — Azure DevOps Git:**
1. Same **Manage → Git configuration → Configure**, but choose **Azure DevOps Git**.
2. **Microsoft Entra ID:** pick the tenant containing your Azure DevOps org (must be linked — Azure DevOps orgs are backed by an Entra tenant).
3. **Azure DevOps account:** your org name (e.g., `dev.azure.com/<org>`).
4. **Project name:** an existing DevOps project, or **+ Create new** if you haven't made one — call it `adf-learning`.
5. **Git repository name:** **Use existing** (the auto-created repo matching your project name) or **Create new**.
6. **Collaboration branch:** `main`.
7. **Root folder:** `/modules/I9-cicd-git-integration/adf`.
8. **Publish branch:** `adf_publish` (default).
9. **Apply**.

**Key UI tell that Git mode is active:** the top toolbar in ADF Studio now shows a **branch-name dropdown** (e.g., "main ▾") next to the factory name, plus **Publish**, **Pull request**, and a pencil/edit icon for "Switch to Live mode" — none of which exist in Live mode.

### 5. EDGE CASES & gotchas
- **Private GitHub repos in an org** frequently fail with "no repositories found in dropdown" even though OAuth succeeded — this is because OAuth alone only grants *user*-level access; the **Azure Data Factory GitHub App** must additionally be installed on the org with explicit access to that repo. This trips up almost everyone the first time and is the single most-asked ADF Git-integration question on Microsoft Q&A.
- **Only one Git configuration per factory** — you cannot connect one ADF instance to two repos, and you cannot connect two different ADF instances to write to the *same* root folder in the *same* repo (their JSON would collide on publish).
- **Switching Git providers later** (e.g., GitHub → DevOps) does **not** migrate history — you're starting a fresh connection; existing JSON files stay in the old repo.
- **Test/Prod factories should generally never be Git-connected.** This is the #1 architectural mistake beginners make: connecting `adf-learning-test` to Git too, then trying to "publish" into it. Test/Prod receive changes via **ARM template deployment** (Subtopics 3, 5, 6), not via their own Git/Publish button. Only your **dev** factory is the authoring surface.
- **Interviewer angle:** "Can two people work in the same ADF Studio session in Git mode without stepping on each other?" — expected answer: yes, because each engineer works in their own **feature branch** (Subtopic 2); the collision risk that exists in Live mode is exactly what Git mode eliminates, *provided* people don't share the same feature branch simultaneously.
- **Quota/limits:** none specific to Git config itself, but Azure DevOps free tier caps you at **5 free users** and **1 free Microsoft-hosted parallel job** (1,800 minutes/month) — plenty for solo learning, worth knowing as an interview/production fact for team-scale reality.

---

## Subtopic 2 — Collaboration Branch vs Feature Branches

### 1. WHAT we are doing
Understanding ADF's two-tier branching model: the **collaboration branch** (almost always `main`) is the single source of truth that ADF treats as "what should eventually be published," while **feature branches** (e.g., `feature/I9-cicd-git-integration`) are short-lived, personal/topic branches where you actually make changes before they're merged into the collaboration branch via pull request.

### 2. WHY we are doing it
If everyone edited `main` directly inside ADF Studio, you're back to the same "no review, no diff, collisions" problem Git mode was supposed to solve — just with extra JSON-diffing pain on top. Feature branches let each engineer (or each of *your* learning sessions) isolate in-progress, possibly-broken changes without affecting the branch that CI/CD watches. The **collaboration branch is special** to ADF specifically because it's the only branch ADF's **Publish** button reads from — publishing from a feature branch is not a supported first-class action in the UI (you must merge to collaboration branch first).

### 3. WHERE ELSE it applies
This is standard **trunk-based development / GitHub Flow**, used identically in application software engineering, Terraform/Bicep infra-as-code repos, and dbt projects. If you've done any software engineering before, this is the exact same discipline — ADF just enforces "collaboration branch = trunk" as a first-class Studio concept rather than a team convention.

### 4. HOW to build it step by step (Azure Portal / ADF Studio)
1. In ADF Studio (Git mode active), top toolbar → branch dropdown (currently showing `main`) → **+ New branch**.
2. **Name:** `feature/I9-cicd-git-integration` (matches the module naming convention from your Master Prompt file).
3. **Base branch:** `main`.
4. Click **Save** — Studio switches you onto the new branch automatically; the dropdown now shows your feature branch name.
5. Build `PL_I9_CopyOrders` (the Copy Data pipeline described in "Dataset for This Module" above), plus its two datasets and the linked services they need (reuse your existing `LS_ADLS_stadflearningdev` if already published to `main` from an earlier module).
6. **Save** in Studio while on a feature branch → this commits JSON to your feature branch in the repo (visible in GitHub/DevOps immediately) — but does **not** touch `main` and does **not** enable the Publish button, because Publish only ever reads from the collaboration branch.
7. When ready to integrate: toolbar → **Create pull request** (GitHub path) or **Create pull request** (DevOps path, opens Azure Repos PR UI) → base = `main`, compare = `feature/I9-cicd-git-integration`.
8. Review the diff (ADF renders a factory-aware diff, not just raw JSON when using the DevOps PR view; GitHub's PR view shows raw JSON diff, which is harder to read but still functional), **Merge pull request**.
9. Back in ADF Studio, switch branch dropdown to `main` — your changes are now present because `main` was updated by the merge.

### 5. EDGE CASES & gotchas
- **You cannot Publish from a feature branch.** The Publish button is greyed out or explicitly disabled unless you're on the collaboration branch. Beginners often panic here thinking Git mode is broken — it's working as designed.
- **Long-lived feature branches rot.** Because ADF's JSON includes auto-generated GUIDs and ordering that can shift between saves, a feature branch left open for weeks while `main` moves on can produce painful, hard-to-read merge conflicts (JSON conflicts are much uglier than code conflicts — no semantic merge). Production teams enforce short-lived branches (days, not weeks) specifically because of this.
- **Naming collisions across simultaneous feature branches:** if two feature branches both create a pipeline named `PL_I9_CopyOrders`, the *second* one merged will conflict on the file path itself (`pipeline/PL_I9_CopyOrders.json`), not just on content — this is a hard blocker in the PR, not a soft warning.
- **Interviewer angle:** "What's the difference between the collaboration branch and the publish branch?" is a very common trick question — beginners conflate them. Collaboration branch = source-of-truth JSON authored by humans; Publish branch = machine-generated ARM output (Subtopic 3). They serve completely different purposes and have completely different content (JSON factory objects vs. ARM template + parameters files).
- No quotas here — this is a pure Git/process concept, not a billable resource interaction.

---

## Subtopic 3 — Publish Branch (`adf_publish`) & ARM Template Generation

### 1. WHAT we are doing
Clicking **Publish** in ADF Studio while on the collaboration branch. This triggers ADF to (a) validate every resource in the factory, (b) compile all the individual JSON files into a single **ARM template** (`ARMTemplateForFactory.json`) plus a matching **parameters file** (`ARMTemplateParametersForFactory.json`), (c) commit those two files into a branch called `adf_publish` (auto-created the first time you publish), and (d) deploy that ARM template **directly to the live `adf-learning-dev` factory** as the final step.

### 2. WHY we are doing it
ADF's native JSON (one file per pipeline/dataset/etc.) is great for human authoring and diffing but is **not** what Azure Resource Manager understands for deployment. ARM only understands ARM templates. So ADF needs a translation step between "human-authored factory JSON in the collaboration branch" and "deployable infrastructure-as-code artifact." The `adf_publish` branch exists so that this **generated, machine-owned artifact has its own home**, completely separate from human-edited source — you never hand-edit files in `adf_publish`; they get overwritten wholesale on every publish.

### 3. WHERE ELSE it applies
This exact "source branch → generated deployment-branch" pattern shows up in **Jekyll/Hugo static sites** (source → `gh-pages` branch), in many **Terraform Cloud** setups (plan artifacts), and conceptually in any build system that separates "what a human wrote" from "what a machine produced for deployment." Recognizing this pattern (source vs. build-artifact separation) is a transferable software-engineering instinct, not an ADF-only trick.

### 4. HOW to build it step by step (Azure Portal / ADF Studio)
1. Ensure you're on the **collaboration branch** (`main`) in the branch dropdown — Publish is disabled otherwise.
2. Top toolbar → **Publish** button (cloud-upload icon).
3. ADF shows a **"Pending changes"** pane listing every new/modified/deleted resource about to be validated (you should see `PL_I9_CopyOrders`, `DS_I9_OrdersCsv_Source`, `DS_I9_OrdersCsv_Sink`, and any new linked service).
4. Click each item (optional) to see inline validation status — a red triangle means a blocking error (e.g., a dataset pointing at a linked service that doesn't exist in this branch yet).
5. Click **Publish**.
6. ADF runs full validation across the entire factory (not just changed resources) — this can surface errors in *unrelated* pipelines from previous modules if something there is broken, which is a deliberate safety net.
7. On success, ADF shows "Publishing..." then "All changes published." Behind the scenes it has: generated the ARM template, committed it + the parameters file to `adf_publish` (creating that branch on first use), and deployed the ARM template to `adf-learning-dev` itself.
8. Verify: switch branch dropdown to `adf_publish` (or check the repo directly in GitHub/DevOps) — you'll see `<rootFolder>/armTemplate/ARMTemplateForFactory.json` and `ARMTemplateParametersForFactory.json` (folder name is a legacy path but content is current-format).
9. Verify live effect: in ADF Studio, click **Live mode / trigger a manual pipeline run** on `PL_I9_CopyOrders` — it should execute against the actual `adf-learning-dev` resources, proving Publish did deploy to the live factory, not just to Git.

### 5. EDGE CASES & gotchas
- **Publish deploys to the *same* factory it's connected to, only.** A very common beginner misconception is "I clicked Publish, does that mean prod got updated too?" — no. Publish only ever affects the factory you're Git-connected to (your dev factory here). Getting changes into test/prod is Subtopics 5/6's job, using the `adf_publish` branch's output as the *input* artifact — Publish itself never touches other factories.
- **Full-factory validation on every publish** means a broken pipeline anywhere in the factory (even one you didn't touch this session) blocks your publish. In production this is exactly why teams keep factories reasonably modular/scoped — a monolithic factory means one bad pipeline can block everyone's publishes.
- **The "Default staging linked service" bug (current, open as of recent GitHub issue tracking):** if you enable **Manage → Factory Settings → Data flow → staging linked service** as a *factory-level default*, the `@microsoft/azure-data-factory-utilities` ARM generator can emit a template with a **circular `dependsOn`** (factory depending on its own child linked service), which fails ARM deployment downstream. Workaround: disable the factory-level default staging linked service and set staging per-data-flow-activity instead, or patch the generated template's `dependsOn` array manually in the pipeline step before deployment.
- **Publish can silently no-op** if there are no pending changes — don't mistake "Publish button greyed out / nothing happens" for a bug; it means your branch already matches what's live.
- **Interviewer angle:** "What actually lives in `adf_publish`, and do you ever hand-edit it?" — Correct answer: ARM template + parameters JSON, machine-generated, **never** hand-edited (edits get blown away on the next publish); this branch is a build artifact, not source.
- **No additional cost** from Publish itself (control-plane operation); cost only appears if pipelines subsequently run.

---

## Subtopic 4 — Azure Data Factory Utilities (npm package) Build Validation

### 1. WHAT we are doing
Using the official npm package `@microsoft/azure-data-factory-utilities` (currently major version `1.x`) to run the **same validation + ARM-export logic that ADF Studio's Publish button runs**, but from the **command line / inside a CI pipeline**, without a human ever clicking Publish. This is what lets a build agent (Azure Pipelines, GitHub Actions) validate and export ARM templates automatically whenever code lands on the collaboration branch.

### 2. WHY we are doing it
Relying on a human to remember to click Publish before every deployment doesn't scale and isn't auditable. By scripting the exact same validation/export step that Publish performs, you get: (a) validation as an automated **CI gate** on every pull request or merge (catch broken pipelines before merge, not after), and (b) a **repeatable, non-interactive** way to produce the ARM template that a Release pipeline or GitHub Actions workflow can consume — critical because you generally do **not** want `adf_publish`'s auto-deploy-to-dev behavior to be your path into test/prod; you want an artifact you control the promotion of.

### 3. WHERE ELSE it applies
This "official vendor CLI wraps the same logic as the portal button" pattern is universal in Azure DevOps: Bicep/ARM `what-if`, `dbt build` mirroring a dbt Cloud job, Databricks Asset Bundles (`databricks bundle validate`) mirroring workspace deploys. Anywhere a portal/UI hides logic that CI needs to run headlessly, expect an official CLI or npm/PyPI package that exposes it.

### 4. HOW to build it step by step (Azure Portal / ADF Studio / local machine)

**A. package.json — create this file in your repo at the ADF root folder** (`/modules/I9-cicd-git-integration/adf/package.json`), same folder where ADF's `factory/`, `pipeline/`, etc. subfolders live:
```json
{
  "scripts": {
    "build": "node node_modules/@microsoft/azure-data-factory-utilities/lib/index"
  },
  "dependencies": {
    "@microsoft/azure-data-factory-utilities": "^1.0.0"
  }
}
```

**B. Test it locally first** (before wiring into CI, so you can debug fast):
```bash
cd modules/I9-cicd-git-integration/adf
npm install
npm run build validate . \
  /subscriptions/<sub-id>/resourceGroups/rg-adf-learning/providers/Microsoft.DataFactory/factories/adf-learning-dev
```
- `validate` mode only checks correctness, produces no output files — use this as your fast PR-gate check.
- To also export the ARM template locally:
```bash
npm run build export . \
  /subscriptions/<sub-id>/resourceGroups/rg-adf-learning/providers/Microsoft.DataFactory/factories/adf-learning-dev \
  ArmTemplateOutput
```
This writes `ArmTemplateOutput/ARMTemplateForFactory.json` + parameters file locally — functionally identical output to what Publish commits to `adf_publish`.

**C. Wire into an Azure Pipelines YAML build stage** (used by Subtopic 5's Release pipeline as its upstream build):
```yaml
trigger:
  - main   # collaboration branch

pool:
  vmImage: 'ubuntu-latest'

steps:
  - task: NodeTool@0
    inputs:
      versionSpec: '20.x'
    displayName: 'Install Node.js'

  - task: Npm@1
    inputs:
      command: 'install'
      workingDir: 'modules/I9-cicd-git-integration/adf'
    displayName: 'npm install ADF utilities'

  - task: Npm@1
    inputs:
      command: 'custom'
      workingDir: 'modules/I9-cicd-git-integration/adf'
      customCommand: >
        run build validate .
        /subscriptions/<sub-id>/resourceGroups/rg-adf-learning/providers/Microsoft.DataFactory/factories/adf-learning-dev
    displayName: 'Validate ADF resources'

  - task: Npm@1
    inputs:
      command: 'custom'
      workingDir: 'modules/I9-cicd-git-integration/adf'
      customCommand: >
        run build export .
        /subscriptions/<sub-id>/resourceGroups/rg-adf-learning/providers/Microsoft.DataFactory/factories/adf-learning-dev
        ArmTemplateOutput
    displayName: 'Export ARM template'

  - task: PublishPipelineArtifact@1
    inputs:
      targetPath: 'modules/I9-cicd-git-integration/adf/ArmTemplateOutput'
      artifact: 'adf-arm-template'
    displayName: 'Publish ARM artifact'
```

### 5. EDGE CASES & gotchas
- **You must run this against the *collaboration branch* checkout, not `adf_publish`.** This build step reads your hand-authored factory JSON (pipeline/, dataset/, etc.) and *produces* the ARM template — it does not consume `adf_publish` at all. Point your Azure Pipeline's trigger at `main`, never at `adf_publish` (triggering off `adf_publish` would create an infinite loop if you ever also had a step that writes back to it).
- **Node version sensitivity:** the package's README explicitly recommends **Active LTS or Maintenance LTS Node versions only** — using a very new or very old Node version is a known source of obscure `npm run build` failures unrelated to your actual ADF content.
- **`npm run build validate` still needs a real factory resource ID**, even though it's "just validating" — it's not fully offline; some validation reaches out to confirm linked-service/resource references are coherent with an actual deployed factory shape.
- **This does NOT require the Az CLI to be logged in on your local machine for the `npm run build` commands themselves** — but the *pipeline task* runs on a hosted agent that needs no Azure auth for validate/export either, since this step only reads local JSON files; auth is only needed later, at actual deployment time (Subtopic 5/6).
- **Interviewer angle:** "Why run validation as a separate CI step instead of just relying on ADF Studio's Publish button?" — Correct answer: Publish only validates+exports for the **dev** factory a human is looking at; you need headless, repeatable validation as a **PR gate** (fails the PR before merge) independent of anyone remembering to click Publish, and you need the exported artifact to feed a controlled multi-environment release process rather than auto-deploying to dev.
- No new billable resource — Azure Pipelines free tier covers this (1 free hosted job, 1,800 min/month).

---

## Subtopic 5 — Azure DevOps Release Pipelines for Multi-Environment Deployment

### 1. WHAT we are doing
Taking the ARM template artifact produced in Subtopic 4 and using an **Azure DevOps Release pipeline** (classic UI-based releases, as opposed to YAML-only pipelines) — or the newer **multi-stage YAML pipeline** equivalent — to deploy that artifact into `adf-learning-dev` and then `adf-learning-test`, as separate **stages**, each with its own environment-specific parameter values.

> Since you're using GitHub as your repo in this module's hands-on practice, you have two valid paths: (1) still use **Azure DevOps Pipelines/Releases** even though your source is on GitHub — Azure DevOps can consume a GitHub repo as its source artifact just fine — or (2) skip this subtopic's hands-on and rely on GitHub Actions for both build and deploy (Subtopic 6). I'll teach Release pipelines fully here since it's an explicit subtopic and a very common enterprise reality (many shops keep GitHub for source but Azure DevOps for release management), but your **Practice Target artifact** only requires you to get ONE of the two deployment mechanisms working end-to-end.

### 2. WHY we are doing it
A **build** produces an artifact (the ARM template). A **release** takes that artifact and **promotes it through a sequence of environments**, typically with **approval gates** between them (e.g., a human must approve before Test → Prod). Classic Release pipelines give you this staged-promotion, approval-gate, and environment-variable-group model as first-class UI concepts, which is why many regulated/enterprise teams still use them even in a YAML-first world (newer multi-stage YAML pipelines can do the same, but with less point-and-click discoverability for approval gates).

### 3. WHERE ELSE it applies
The "one build, many deploy-stages with approval gates" model is standard for **any** ARM/Bicep-based Azure resource (App Services, Function Apps, AKS manifests) — not ADF-specific. Recognizing "build once, deploy the *same* validated artifact to N environments with parameter substitution" as the core CI/CD principle (never rebuild per-environment — that reintroduces "works on my machine" drift) is the actual transferable lesson.

### 4. HOW to build it step by step (Azure Portal / Azure DevOps)

**Prerequisite — Service Connection (so DevOps is allowed to deploy ARM into your subscription):**
1. Azure DevOps → your project → **Project Settings** (bottom left) → **Service connections** → **New service connection**.
2. Choose **Azure Resource Manager** → **Workload identity federation (automatic)** — this is the current Microsoft-recommended, secret-free auth method (replaces the older "Service principal (manual)" approach that required storing a client secret).
3. Scope level: **Subscription**. Pick your subscription and `rg-adf-learning` (or subscription-wide if you'll deploy other RGs later).
4. Name it `sc-adf-learning-deploy`. Grant access permission to all pipelines (fine for a solo learning project; in real teams you'd restrict this).

**Build pipeline (if not already created from Subtopic 4):**
1. Azure DevOps → **Pipelines** → **New pipeline** → select GitHub as source (authorize DevOps to access your GitHub repo if prompted) → **Existing YAML file** → point at the YAML from Subtopic 4 saved as `modules/I9-cicd-git-integration/devops/azure-pipelines-build.yml`.
2. Run it once manually to confirm the `adf-arm-template` artifact publishes successfully.

**Release pipeline (classic UI):**
1. Azure DevOps → **Pipelines → Releases** → **New pipeline**.
2. **Select a template:** choose **Empty job** (don't use a canned template — ADF isn't in the built-in gallery).
3. **Stage 1** — rename to `Deploy-Dev`.
4. Click **Add an artifact** → **Build** → source = your build pipeline from above → **Add**.
5. In `Deploy-Dev` stage → **+ Add a task** to the Agent job:
   - **ARM Template Deployment** task (search "ARM template deployment" in the task picker).
   - **Deployment scope:** Resource Group.
   - **Azure Resource Manager connection:** `sc-adf-learning-deploy`.
   - **Subscription:** your subscription.
   - **Resource group:** `rg-adf-learning`.
   - **Location:** your region.
   - **Template:** browse to `$(System.DefaultWorkingDirectory)/adf-arm-template/ARMTemplateForFactory.json`.
   - **Template parameters:** browse to `.../ARMTemplateParametersForFactory.json`.
   - **Override template parameters:** here you override `factoryName` to `adf-learning-dev` explicitly (protects you if the exported default doesn't match) and any Subtopic-7-style environment parameters.
   - **Deployment mode:** **Incremental** (never **Complete** — Complete mode deletes any resource in the RG not present in the template, which is catastrophic if your RG has anything else in it, e.g., your storage account).
6. **Clone Stage 1** to create **Stage 2**, rename `Deploy-Test`. Change its **Override template parameters** → `factoryName` = `adf-learning-test`, and any other environment-specific values (e.g., different storage account name if test uses a separate one).
7. On `Deploy-Test` stage → **Pre-deployment conditions** (lightning-bolt icon on the stage) → **Pre-deployment approvals** → **Enabled** → add yourself as approver. This forces a manual click-to-approve before Test gets updated — simulating the real-world "someone signs off before promoting" gate.
8. **Create release** → runs `Deploy-Dev` automatically → pauses before `Deploy-Test` awaiting your approval → approve → `Deploy-Test` runs.
9. Verify in both `adf-learning-dev` and `adf-learning-test` (switch each into Live/Studio view) that `PL_I9_CopyOrders` and its datasets/linked services now exist identically (parameter values aside).

### 5. EDGE CASES & gotchas
- **Incremental vs Complete deployment mode is the single highest-stakes checkbox in this entire module.** Complete mode will delete unrelated resources in the target resource group that aren't declared in the ARM template. Always Incremental for ADF factory deployments unless you have a very specific, well-understood reason otherwise.
- **The exported ARM template hardcodes the source factory's linked-service connection strings/endpoints by default** unless you've parameterized them (Subtopic 7) — deploying as-is to `adf-learning-test` without parameter overrides will silently point test's linked services at **dev's** storage account, which is a very common, very confusing first-timer bug ("why does my test factory's pipeline write into my dev container?").
- **Classic Release pipelines are in "maintenance mode conceptually"** — Microsoft continues to support them, but new features increasingly land in YAML multi-stage pipelines first. For learning purposes, understand both exist and map to the same underlying concepts (stages, approvals, artifacts); real-world job postings still reference "Release pipelines" heavily because so many existing enterprise setups use them.
- **Service connection permission scope creep:** granting a service connection Owner/Contributor at the *subscription* level is overly broad for a learning project — scope to the resource group when possible, and note in an interview that **least-privilege service connections** are a standard security review point.
- **Interviewer angle:** "Why deploy the *same* ARM artifact to both dev and test instead of re-running Publish separately against each?" — Correct answer: re-publishing per-environment means each environment could theoretically diverge (different validation pass, different point-in-time code); deploying one immutable, already-validated artifact to N environments guarantees they're running identical logic, differing only in parameters — this is the entire point of "build once, deploy many."
- **Cost control:** Release pipeline runs themselves are free within the Azure DevOps free tier's parallel-job minutes; only the ADF pipeline **runs** it might trigger (if you add a post-deployment trigger-run step) cost anything, and Copy Data activities against a 5-row CSV are pennies-level.

---

## Module I9 Progress Tracker (after Part 1)

| # | Subtopic | Status |
|---|---|---|
| 1 | Git integration setup (Azure DevOps Git vs GitHub) | ✅ Done |
| 2 | Collaboration branch vs feature branches | ✅ Done |
| 3 | Publish branch (`adf_publish`) & ARM template generation | ✅ Done |
| 4 | Azure Data Factory Utilities (npm package) build validation | ✅ Done |
| 5 | Azure DevOps Release pipelines for multi-environment deployment | ✅ Done |
| 6 | GitHub Actions deployment workflow | ⬜ Remaining — Part 2 |
| 7 | ARM template parameterization (parameters.json) across dev/test/prod | ⬜ Remaining — Part 2 |
| 8 | Global parameters for environment config | ⬜ Remaining — Part 2 |
| 9 | Automated testing of pipelines pre-deployment | ⬜ Remaining — Part 2 |
| 10 | Rollback strategy for failed deployments | ⬜ Remaining — Part 2 |

**Continuation instruction to paste back:** *"Continue Module I9, Part 2 of 2 — cover remaining subtopics 6–10 (GitHub Actions deployment workflow; ARM template parameterization across dev/test/prod; global parameters for environment config; automated testing of pipelines pre-deployment; rollback strategy for failed deployments), then give the full Module I9 Mastery Check."*

---

## Cost Control — Interim Cleanup (safe to do now if pausing before Part 2)

You do **not** need to delete `adf-learning-test` between Part 1 and Part 2 — Data Factory has no idle/compute cost simply for existing (unlike Databricks clusters or SQL DB DTUs). Nothing here is accruing cost while idle. If you want to be extra safe:
- Delete the DevOps Release's triggered pipeline **runs' history** is unnecessary (history costs nothing).
- No compute to pause. **No action required** to avoid billing between sessions.

Full end-of-module cleanup (delete `adf-learning-test` entirely if you don't want it lingering) is deferred to the end of Part 2, since Subtopics 6–10 will deploy into it again.
