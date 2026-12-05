# CI/CD

One Jenkins pipeline, [`Jenkinsfile`](../../Jenkinsfile), tests every branch and deploys the
deploy branch, `main`. On a feature branch it only tests. On the deploy branch each part deploys
only when its own files changed since the last good build, and checks itself after.
No secret is in the repository: every credential comes from Vault at the moment a step
uses it.

```mermaid
flowchart TB
    DEV(["engineer"]) -- "1 · git push" --> GH[("GitHub")]
    GH -- "2 · webhook" --> TEST["<b>Test</b><br/>11 suites in parallel, every branch"]
    TEST -- "3 · deploy branch only" --> RAG

    subgraph DEPLOY["Deploy, each part only when its files changed"]
        RAG["<b>RAG pipeline</b><br/>image · handbook to MinIO · one run"]
        SP["<b>Stream push job</b><br/>synced · restarted · still running"]
        MCP["<b>MCP servers</b><br/>image · Helm rolling update · check"]
        CX["<b>Context agent</b><br/>prompt gate"]
        RK["<b>Risk agent</b><br/>prompt gate"]
        CO["<b>Coordinator agent</b><br/>prompt gate · UI check"]
        RAG --> SP --> MCP --> CX --> RK --> CO
    end

    VA[("Vault")] -. "credentials at each use" .-> DEPLOY
    MLF[("MLflow<br/>prompt registry")] <--> CX & RK & CO

    classDef key fill:#1d4ed8,stroke:#1e3a8a,stroke-width:2px,color:#ffffff
    classDef store fill:#0f766e,stroke:#134e4a,color:#ffffff
    class TEST key
    class VA,MLF,GH store
```

The stages for the APIs, the model server, the training pipeline and the Airflow DAGs run
in the same pipeline, before these; they are in [`Jenkinsfile`](../../Jenkinsfile).

## How a push reaches Jenkins

Jenkins reads the repository through GitHub's API (GitHub Branch Source). On every push or
pull request GitHub calls Jenkins with a signed webhook, and Jenkins builds what moved within
a minute. Each build reports back to GitHub, so a commit or pull request shows a status ✅ or ❌.

| Rule | How | Where |
|---|---|---|
| The deploy branch is `main` | `DEPLOY_BRANCH`; every other branch and every pull request is only tested | [`Jenkinsfile:34`](../../Jenkinsfile#L34) |
| Branches and pull requests are built | a branch with an open pull request is built once, as the pull request merged into its target; pull requests from forks are not built, so no outside code runs with the credentials | [`cicd/jenkins/jenkins.yaml:68`](../../cicd/jenkins/jenkins.yaml#L68) |
| GitHub calls Jenkins | a webhook to `/github-webhook/` on pushes and pull requests | GitHub, Settings → Webhooks |
| Only GitHub can call it | GitHub signs each call with a shared secret; Jenkins drops a call whose signature doesn't match | [`cicd/jenkins/jenkins.yaml:22`](../../cicd/jenkins/jenkins.yaml#L22), Vault `ci/github-webhook` |
| Jenkins reads GitHub with its own token | scans, checkouts, the ✅ or ❌, and the rollout job's pushes | Vault `ci/github`, the credential `github` |
| A missed call is caught | Jenkins also scans every 5 minutes; this is how a local Jenkins, which GitHub can't reach, finds a push | [`cicd/jenkins/jenkins.yaml:100`](../../cicd/jenkins/jenkins.yaml#L100) |

The GitHub token needs read and write on the repository's contents (the rollout job pushes),
read on pull requests, and write on commit statuses.

Setting up the webhook, once per cloud session:

1. `./infra/session.sh up` prints the webhook URL as its last line:
   `https://jenkins.<gateway IP>.sslip.io/github-webhook/`.
2. Copy the secret without printing it:
   `vault kv get -mount=secret -field=secret ci/github-webhook | pbcopy`.
3. On GitHub, open the repository's **Settings → Webhooks → Add webhook**. Paste the URL and
   the secret, pick `application/json`, **Disable** SSL verification (the gateway's
   certificate comes from the cluster's own CA), and pick the events **Pushes** and
   **Pull requests**.
4. Each new session has a new gateway IP, so edit the webhook's URL after every `up`.

To check it, push a commit and open the webhook's **Recent Deliveries**: the delivery should
show a 200, and Jenkins should build the branch within a minute. A delivery with a wrong
secret is refused.

![GitHub's deliveries to Jenkins: the first ping and an opened pull request, both accepted](../../images/ci_cd/19-github-webhook-deliveries.png)

![Jenkins builds the pull request as its own job, tests only](../../images/ci_cd/20-jenkins-pull-request-built.png)

![The pull request's checks: Jenkins' build of the merge passed](../../images/ci_cd/21-github-pull-request-checks.png)

## How the pipeline decides

| Rule | How | Where |
|---|---|---|
| Test every branch | 11 suites in parallel, each in its own environment; a coverage gate fails a suite under 90% | [`Jenkinsfile:38`](../../Jenkinsfile#L38), [`cicd/test.sh:16`](../../cicd/test.sh#L16) |
| Deploy only the deploy branch, only what changed | `deploying(paths)` diffs the paths against the last successful build | [`Jenkinsfile:344`](../../Jenkinsfile#L344) |
| Deploy everything on demand | the `DEPLOY_ALL` parameter | [`Jenkinsfile:17`](../../Jenkinsfile#L17) |
| One build at a time, every image tagged with its commit | `disableConcurrentBuilds()`, `TAG` = the short commit | [`Jenkinsfile:13`](../../Jenkinsfile#L13), [`Jenkinsfile:31`](../../Jenkinsfile#L31) |
| No secret in the code | Jenkins logs in to Vault with an AppRole, and each credential is a Vault path, bound only inside the step that uses it | [`cicd/jenkins/jenkins.yaml:17`](../../cicd/jenkins/jenkins.yaml#L17), [`cicd/jenkins/jenkins.yaml:36`](../../cicd/jenkins/jenkins.yaml#L36) |

## The RAG data pipeline

Every push runs the `rag` tests ([`Jenkinsfile:49`](../../Jenkinsfile#L49)): 128 tests at
99.7% coverage, and first the pinned embedding model is fetched and checked against its
hashes ([`cicd/test.sh:19`](../../cicd/test.sh#L19)).

On the deploy branch, when the RAG code, its DAG, the Airflow image or the DataHub contract
changed, the `RAG pipeline` stage ([`Jenkinsfile:221`](../../Jenkinsfile#L221)):

| Step | What it does | Where |
|---|---|---|
| Build | the Airflow image, which embeds one sentence with the pinned model, so a broken pin or wheel fails here | [`Jenkinsfile:226`](../../Jenkinsfile#L226) |
| Copy the handbook | from git to `s3a://fraudstream/rag/handbook`, with MinIO's login from Vault | [`Jenkinsfile:231`](../../Jenkinsfile#L231) |
| Check the image Airflow runs | yellow when Airflow still runs an older image: recreating it would kill running tasks, so a person does it | [`Jenkinsfile:244`](../../Jenkinsfile#L244) |
| Run the DAG and wait | `fraudstream_rag_index`, up to 30 minutes; the build fails unless the run succeeds, golden questions included | [`Jenkinsfile:250`](../../Jenkinsfile#L250), [`cicd/run_dag.sh`](../../cicd/run_dag.sh) |

The DAG files reach Airflow through the `Airflow pipelines` stage, which syncs them and
fails on any import error ([`Jenkinsfile:192`](../../Jenkinsfile#L192)).

![The rag tests on a feature branch](../../images/rag/03-jenkins-tests.png)

![The deploy stages, RAG pipeline among them](../../images/rag/04-jenkins-deploy.png)

![The run Jenkins triggered in Airflow](../../images/rag/05-jenkins-dag-run.png)

## The MCP servers and the agents

The MCP servers deploy before the agents that use them
([`Jenkinsfile:279`](../../Jenkinsfile#L279)): the image `fraudstream-mcp:<commit>` is built,
both servers are upgraded with Helm, a rolling update rolled back on failure, and
`k8s/mcp/check.sh` checks every gateway rule. A failure here stops the agent stages.

| Stage | Runs when these change | Where |
|---|---|---|
| MCP servers | the servers, their image, values or the chart | [`Jenkinsfile:2`](../../Jenkinsfile#L2), [`Jenkinsfile:279`](../../Jenkinsfile#L279) |
| Context agent (pulls data) | its prompt or YAML, the shared agent code, or the MCP servers | [`Jenkinsfile:286`](../../Jenkinsfile#L286) |
| Risk agent | its prompt or YAML, the shared agent code, or the MCP servers | [`Jenkinsfile:299`](../../Jenkinsfile#L299) |
| Coordinator agent | its prompt or YAML, either specialist, or the MCP servers; then the kagent UI through the gateway | [`Jenkinsfile:318`](../../Jenkinsfile#L318) |

### The system prompt from a prompt registry

Each agent's system prompt is managed in **MLflow's Prompt Registry**, which plays the part
of Langfuse here: the text lives in git (`agents/prompts/<agent>.md`), every change is a new
version in MLflow, and aliases say which version runs. The agent reads its prompt from a
ConfigMap rendered from that version ([`agents/context-agent.yaml:28`](../../k8s/agents/context-agent.yaml#L28)).

| Prompt tool step | Where |
|---|---|
| Refuse a prompt that is blank, over 4,000 characters, or holds `{{`, which MLflow and kagent read as a variable | [`fraudstream_agents/prompts.py:30`](../../agents/src/fraudstream_agents/prompts.py#L30) |
| Register a new version only when the text changed | [`fraudstream_agents/prompts.py:44`](../../agents/src/fraudstream_agents/prompts.py#L44) |
| Point an alias at a version | [`fraudstream_agents/prompts.py:55`](../../agents/src/fraudstream_agents/prompts.py#L55) |
| Render a version into the agent's ConfigMap, annotated `prompts:/<agent>/<n>` | [`fraudstream_agents/prompts.py:61`](../../agents/src/fraudstream_agents/prompts.py#L61) |

### The prompt gate

Each agent stage runs [`cicd/deploy_agent.sh <agent>`](../../cicd/deploy_agent.sh):

1. Register the prompt from git and point `candidate` at it ([`cicd/deploy_agent.sh:88`](../../cicd/deploy_agent.sh#L88)).
2. Render `@candidate` into the ConfigMap and apply the agent
   ([`cicd/deploy_agent.sh:50`](../../cicd/deploy_agent.sh#L50)).
3. Wait until kagent runs it: the agent's new golden snapshot taken
   ([`cicd/deploy_agent.sh:35`](../../cicd/deploy_agent.sh#L35)).
4. Ask the agent's eval questions ([`cicd/deploy_agent.sh:58`](../../cicd/deploy_agent.sh#L58)).
5. On a pass, `production` moves to the candidate and the agent is published to
   agentregistry ([`cicd/deploy_agent.sh:93`](../../cicd/deploy_agent.sh#L93)). On a fail,
   the production prompt and the last good Agent YAML go back, `candidate` is dropped, and
   the build fails ([`cicd/deploy_agent.sh:61`](../../cicd/deploy_agent.sh#L61)).

**A broken prompt is rolled back.** The context agent's prompt was replaced with one that
answers from memory, and its customer tool taken out. Its eval questions failed and the
deploy put production v7 back:

![A broken context-agent prompt rolled back](../../images/ci_cd/13-agent-deploy-rolled-back.png)

![During the deploy: candidate on the broken v8, production on v7](../../images/ci_cd/14-mlflow-prompt-candidate.png)

**CI: a feature branch is only tested**, the agent stages skipped:

![Feature branch, agent stages skipped](../../images/ci_cd/15-ci-feature-branch-agents-skipped.png)

**The coordinator, before and after a merge.** Before, it ran prompt v1. The branch moved
its decision line last; with that prompt it dropped the model's threshold, so the gate failed
v2 and v3 and v1 stayed in production. The revert registered the old text as v4, which
passed:

![Coordinator before: production on v1](../../images/ci_cd/16-before-coordinator-production.png)

![The agent stages, all green](../../images/ci_cd/17-cd-agents-stage-view.png)

![Coordinator after: production on v4; v2 and v3 hold no alias](../../images/ci_cd/18-after-coordinator-production.png)

## The stream feature jobs

The Flink job and the Feast stream push job write the streaming features to the offline and
online stores ([05_feature_store_pipelines.md](05_feature_store_pipelines.md)). Every push
runs the `feature_store` tests, the push job's included ([`Jenkinsfile:44`](../../Jenkinsfile#L44)),
and the `root` suite, which tests the Flink job's code ([`Jenkinsfile:41`](../../Jenkinsfile#L41)).

On the deploy branch, when the push job's code, the feature repo or the shared code changed,
the `Stream push job` stage ([`Jenkinsfile:256`](../../Jenkinsfile#L256)) copies the code to
the folder the service runs from, restarts `fraudstream-feast-stream-push`, and fails unless it
is still running 30 seconds later with no restart ([`Jenkinsfile:270`](../../Jenkinsfile#L270)).
Kafka offsets are committed only after a flush, so a restart loses no window.

In the run above the stage is yellow: the push job was not running at the time, so its code
was copied but not restarted, as the stage says.

## Secrets

| Secret | Lives in | Used by |
|---|---|---|
| Jenkins's own Vault login | an AppRole | every credential below |
| MinIO login | Vault `platform/minio`, the Jenkins credential `minio` | copying the handbook |
| Gateway user and password | Vault `platform/gateway`, the credential `gateway` | the gateway checks after each deploy |
| GitHub token | Vault `ci/github`, the credential `github` | scanning the repository |
| GitHub webhook secret | Vault `ci/github-webhook`, the credential `github-webhook` | checking each webhook call came from GitHub |
| MCP, A2A and LLM keys | Vault, synced into Kubernetes Secrets by External Secrets | the agents |

## Where things are

| What | Where |
|---|---|
| The pipeline | [`Jenkinsfile`](../../Jenkinsfile) |
| Test suites | [`cicd/test.sh`](../../cicd/test.sh) |
| Jenkins image and configuration | [`cicd/jenkins/`](../../cicd/jenkins/) |
| Running a DAG and waiting | [`cicd/run_dag.sh`](../../cicd/run_dag.sh) |
| Syncing the Airflow and push job code | [`cicd/sync_airflow.sh`](../../cicd/sync_airflow.sh) |
| The agent deploy and its prompt gate | [`cicd/deploy_agent.sh`](../../cicd/deploy_agent.sh), [`agents/src/fraudstream_agents/prompts.py`](../../agents/src/fraudstream_agents/prompts.py) |
| The prompts | [`agents/prompts/`](../../agents/prompts/) |
| The other stages | [`Jenkinsfile`](../../Jenkinsfile) |
| Screenshots | [`images/ci_cd/`](../../images/ci_cd/), [`images/rag/`](../../images/rag/) |
