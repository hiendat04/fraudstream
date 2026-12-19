# FraudStream

I built FraudStream to see what it takes to run a fraud model when the data feeding it is messy. It’s an end-to-end platform deployed on Google Cloud Platform, built around three areas of
engineering: data engineering, MLOps, and LLMOps. 
 
On the data side, I generate batch and streaming transactions with late arrivals, duplicates, schema changes, and traffic spikes. That gives me a way to test whether the pipelines
keep data quality and lineage intact and handle events according to when they actually happened. On the ML side, I train and test the fraud model, deploy it through CI/CD, and run
it on GKE so inference can scale with traffic. The LLMOps side adds an AI agent that helps investigators look up a transaction, understand what the model flagged, and decide what to
check next. 
 
The goal was to build a production-grade project and work through the problems that show up when all three parts have to run together.

## Contents

- [At a glance](#at-a-glance)
- [See it run](#see-it-run)
- [Tech stack](#tech-stack)
- [Highlights](#highlights)
- [Design decisions](#design-decisions)
- [How it fits together](#how-it-fits-together): the two platforms, and the CI/CD pipeline
- [What's inside](#whats-inside): every part, with its doc
- [Known limits](#known-limits)
- [Quick start](#quick-start)
- [Tests](#tests)
- [Repository layout](#repository-layout)

## At a glance

| Area | Result                                                                                                                                                                                                                                              |
|---|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Docker | Batch image size reduced from 13.2 GB to 1.55 GB on disk (**88.26%**) |
| Spark | Silver sort time reduced from 665 s to 39 s per task (**94.14%**) with AQE and 800 shuffle partitions; skewed join task time reduced from 1 hour to 28 s (**99.22%**) |
| Flink | Unread Kafka messages increased from 580,000 to 990,000 (**70.69%**) before the optimization and now decrease with chaining and parallelism 4; task count reduced from 30 to 6 (**80.00%**); too-late record rate reduced from 61% to 28% (**54.10%** relative reduction), with **80% more** feature rows using a watermark measured from real delays |
| Iceberg | Customer lookup time reduced from 2.33 min to 5.06 s (**96.38%**) by partitioning; streaming table query time reduced from 3.75 s to 209 ms (**94.43%**) after compaction |
| PostgreSQL | Customer payment lookup time reduced from 335 ms to 0.075 ms (**99.98%**) with an index |
| Serving | p95 **280 ms**, p99 **390 ms**, **0 of 15,000** failed at 50 req/s over HTTPS                                                                                                                                                                       |
| Releases | **2,000 of 2,000** requests served through a failed release and its rollback                                                                                                                                                                        |
| LLM serving | Time to first token (TTFT) reduced from 13.0 s to 5.1 s (**60.77%**) and output speed increased from 4.0 to 7.6 tokens/s (**90.00%**) with Q4_0 weights; median first token **4x** sooner with llm-d's cache-aware routing |
| Agent fleet | 20 conversations in **57 MiB** on 3 workers, against 140–300 MiB as an oridinary pod each; a conversation starts in **2.06 s**                                                                                                                                 |
| Tests | **100%** line and branch coverage on the APIs, **86.2%** mutation score                                                                                                                                                                             |
| Fraud detection model | test PR-AUC **0.028** against a 1.6% fraud rate (1.77x chance), on a time-ordered split; [why it's low](#about-the-models-score)                                                                                                                    |

### About the model's score

The PR-AUC is low on purpose, and it's honest. The data is synthetic, and the generator's
strongest reason for fraud, a customer belonging to a fraud ring, never reaches the data
the model sees. Every driver that does reach it is already a feature. The notebook and the
distributed pipeline match to the third decimal (0.0279 and 0.0283), so nothing leaks. The
platform around the model is the point, and it found where the missing signal is: ten
shared devices carry 28.6% of all fraud, and the model catches 15% of it
([21_memgraph.md](docs/ml_and_llm/21_memgraph.md)).

## See it run

Watch a walkthrough of FraudStream running on Google Kubernetes Engine (GKE).

https://github.com/user-attachments/assets/893f8aa1-ad9f-437b-ada8-081e561c004a

An analyst asks the coordinator agent who has to agree before a payment is blocked. It asks
the risk agent, which finds the rule in the handbook and cites the section it came from:

![The coordinator's answer: when to block a payment and the four-eyes rule, cited from the handbook](images/multi_agents/09-coordinator-policy-answer.png)

Under a load test, KEDA adds inference API pods, and Grafana shows the model's answer
time falling as they take traffic:

![Grafana during a load test: answer time, gateway traffic and KEDA replicas](images/observability/03-grafana-web-apis-model-and-replicas.png)

The three batch pipelines in Airflow, each started by the previous one's validated data:

![The three Airflow DAGs, each run green](images/airflow/dag_run_sequence.png)

## Tech stack

| Layer | Tools |
|---|---|
| Data | Kafka, Spark, Flink, Iceberg, MinIO, lakeFS, Trino, PostgreSQL, Airflow, DataHub |
| ML | Feast, Redis, Kubeflow Pipelines and Trainer, XGBoost, MLflow, KServe, NannyML, Memgraph |
| LLM | Qwen3 on llama.cpp, llm-d, agentgateway, kagent, Agent Substrate (gVisor), MCP, A2A, agentregistry, pgvector |
| Platform | Docker, Kubernetes (kind and GKE), Helm, KEDA, NGINX Ingress, cert-manager, Vault, External Secrets, Terraform, Ansible, Jenkins |
| Observability | Prometheus, Grafana, OpenTelemetry, Jaeger, Fluent Bit, Elasticsearch, Kibana |
| Code and tests | Python, FastAPI, PySpark, PyFlink, pytest, Hypothesis, CrossHair, mutmut, Locust, Testcontainers |

## Highlights

- **Batch and streaming, one lakehouse.** Spark and Flink write to the same Iceberg
  catalog on MinIO, and Trino queries both. Flink handles late data with a watermark
  calibrated from the measured p95 delay, so a fraud label that arrives weeks late still
  joins the exact streaming features from that moment.
- **Bad data stops early.** The raw CSVs sit in lakeFS: each batch run writes to its own
  branch and merged into `main` only after its checks pass. Airflow DAGs start each other
  only on validated data, and DataHub shows the lineage and the check results.
- **Training and serving see the same features.** Each payment sees only history up to
  the day before it, through a Feast store (Redis online, Iceberg offline). Distributed XGBoost on Kubeflow, and every model in
  MLflow is linked to the Iceberg snapshot of the exact rows it trained on.
- **Production-style serving.** KServe, the inference and context APIs on Kubernetes with
  KEDA autoscaling and automatic Helm rollback. Knative Eventing routes inference events to
  Alibi Detect for live drift monitoring. NGINX provides HTTPS, authentication, and rate limiting,
  with secrets managed through Vault.
- **Watched, and never swapped blind.** Every payment leaves a trace, a log line and a
  count. A daily pipeline catches drift without waiting for labels and starts
  retraining. A new model version takes a share of real traffic, and a Jenkins job steps
  it up or rolls it back, each step a commit.
- **Shipped by CI/CD, to the cloud production environment.** Jenkins tests every branch and
  deploys `main`, agents only after their eval questions pass. Terraform and Ansible bring
  the platform up on GKE and down again, with a budget and a leftover check.

## Design decisions

- **The ML layer decides; the LLM layer explains.** A 4B model can be wrong, so it never
  scores a payment. The agents read the model's score through MCP tools and can't change
  it, so every decision stays reproducible and tested.
- **Split by time, judged by PR-AUC.** A random split would let the model train on the
  future. At 1.6% fraud, a model that flags nothing is 98% accurate, so accuracy is
  ignored: PR-AUC drives early stopping and judges every version, and the threshold is
  fitted on validation, not left at 0.5.
- **The model inside its image.** The image tag names the model version it carries, so a
  pod starts without MLflow or MinIO, and the tag says exactly what is served.
- **Two stores for the same rows.** Iceberg on MinIO keeps every row for training and
  history. PostgreSQL keeps a recent window, indexed for fast lookups and quick SQL.
- **A sandbox per conversation, not a pod per agent.** Each conversation runs in its own
  gVisor sandbox, so one analyst's payment can't leak into another's chat, and it starts
  in about 2 s from a snapshot. The trade-off is Substrate's fixed 370 MiB, which uses less
  memory than a pod per conversation only past 30 to 50 conversations
  ([13_agent_fleet.md](docs/ml_and_llm/13_agent_fleet.md)).

## How it fits together

### The data and ML platform

![FraudStream architecture](images/architecture/data-and-ml-platform.svg)



### How a payment's features stay correct

A fraud detection model fails quietly when it trains on features it won't have when it
serves, or on history from after the payment. One payment's features, from the event to
the score:

```mermaid
sequenceDiagram
    participant E as payment event
    participant F as Flink
    participant I as Iceberg
    participant T as training
    participant R as Redis, online
    participant A as inference API

    E->>F: arrives, maybe hours late
    Note over F: watermark = latest event time − p95 delay,<br/>measured at 3 h 18 m, not guessed
    F->>R: 5-minute window features
    Note over F: Events up to 40 min late correct the window<br/>Later events go to financial_transactions_late without being dropped
    F->>I: every clean event, late ones included
    I->>T: point-in-time join
    Note over I,T: history ends the day before the payment, split by time
    A->>R: the payment's features
    Note over A: only values from before the payment,<br/>no older than 31 or 91 days (1 h for streams)
    A->>A: the same 51 features the model trained on
```

Late data is corrected, not lost. Training never sees the future. Serving refuses any
value older than training would have used.

### The LLM platform

![FraudStream LLM platform](images/architecture/llm-platform.svg)

The ML layer decides; the LLM layer explains. The fraud detection model scores every
payment, and nothing in the LLM layer can change that score. A user asks the
coordinator why a payment was flagged. The sandboxed coordinator asks two sandboxed specialists,
and they answer from the same features and the same model, through MCP tools.


### Production deployment

```mermaid
flowchart TB
    DEV(["engineer"]) -- "1 · git push" --> GH[("GitHub")]
    GH -- "2 · webhook" --> TEST
    USER(["analyst · client"]) -- "HTTPS" --> IP

    subgraph GCP["Google Cloud · built by Terraform, its state in Cloud Storage"]
        subgraph NET["VPC network · subnet · firewall"]
            subgraph VM["Compute Engine VM · set up by Ansible"]
                TEST["<b>Jenkins · Test</b><br/>11 suites in parallel<br/>on every branch"]
                TEST -- "3" --> GATE{"main?"}
                GATE -- "no" --> STOP(["tested only"])
                GATE -- "4 · yes" --> APIS
                subgraph DEPLOY["Jenkins deploys, in order · each part only when its files changed"]
                    APIS["<b>Web APIs</b> ×3<br/>build · helm upgrade<br/>new version and gateway checked, or rolled back"]
                    MODEL["<b>Model server</b><br/>the model inside its image · split checked"]
                    TRAIN["<b>Training pipeline</b><br/>a new Kubeflow version"]
                    AIR["<b>Airflow pipelines · stream push job</b><br/>synced · DAGs import · still running"]
                    RAG["<b>RAG pipeline</b><br/>handbook to MinIO · one run, eval questions"]
                    MCP["<b>MCP servers</b><br/>installed · tools checked"]
                    AG["<b>Agents</b> ×3<br/>prompt as candidate · eval questions pass,<br/>then production and agentregistry, or rolled back"]
                    APIS --> MODEL --> TRAIN --> AIR --> RAG --> MCP --> AG
                end
                RO["<b>Model rollout job</b><br/>20%, 40%, 60%, then 80%<br/>promote · roll back · hold"]
                VA[("Vault")]
                ST[("Airflow · PostgreSQL · Redis<br/>MLflow · MinIO")]
            end
            IP["static IP<br/>NGINX gateway"]
            GKE["<b>GKE cluster</b><br/>web APIs · model · Kubeflow<br/>MCP servers · agents · LLMs"]
        end
        AR[("Artifact Registry<br/>images, tagged by commit")]
    end

    DEPLOY -- "push images" --> AR
    AR -- "pull" --> GKE
    DEPLOY -- "helm · kubectl" --> GKE
    AIR -. "DAGs synced" .-> ST
    MODEL -- "5 · a new canary" --> RO
    RO -. "6 · each step a commit" .-> GH
    VA -. "credentials at each use" .-> DEPLOY
    IP --> GKE
    GKE -. "stores by their local names" .-> ST

    classDef key fill:#1d4ed8,stroke:#1e3a8a,stroke-width:2px,color:#ffffff
    classDef store fill:#0f766e,stroke:#134e4a,color:#ffffff
    classDef llm fill:#f3e8ff,stroke:#7c3aed,color:#0f172a
    class TEST,RO,GKE key
    class GH,VA,AR,ST store
    class RAG,MCP,AG llm
```

1. **Push.** Every branch is pushed to GitHub.
2. **Run.** GitHub's webhook starts Jenkins, on the Compute Engine VM.
3. **Test.** All 11 test suites run in parallel, on every branch.
4. **Deploy.** On `main`, each part deploys only when its own files changed, and checks
   itself after. Jenkins pushes each image to Artifact Registry, tagged with its commit,
   and Helm rolls it out on GKE. An API answers with the new version and passes the
   gateway check, or Helm rolls it back. An agent's prompt reaches production only when
   its eval questions pass. The MCP servers go before the agents that use them.
5. **Canary.** A new model version starts the rollout job.
6. **Rollout.** It steps the canary up while it behaves like production, and commits each
   step, so Git always says what the cluster serves.

The purple stages deploy the LLM platform. Jenkins reads every credential from Vault at
the moment a step uses it. `infra/session.sh up` builds the Google Cloud side with
Terraform and sets up the VM with Ansible; from then on, every push to `main` deploys
to GKE ([17](docs/ml_and_llm/17_infrastructure_as_code.md)).

## What's inside

| Area | What it does                                                                                                                                                                                                                                                                           | Docs                                                                                                                                                                                      |
|---|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **Data engineering** |                                                                                                                                                                                                                                                                                        | |
| Docker | The batch image size reduced from 13.2 GB to 1.55 GB on disk (**88.26%**) using two slim stages with locked dependencies and a non-root user                                                                                                                                           | [01_docker.md](docs/data_engineering/01_docker.md) |
| Data generation | **663 million** offline rows (**115 GB** of CSV in MinIO) and **512,500 stream events**, with skew, schema change, duplicates, late and out-of-order data planted on purpose                                                                                                           | [02_data_generator.md](docs/data_engineering/02_data_generator.md) |
| Processing jobs | Spark takes the batch data from Bronze to Silver to Gold, with point-in-time features and labels; Flink dedupes the stream into five-minute windows with a measured watermark. Skew, spill, schema change, duplicates and late events are each handled and measured against a baseline | [03_processing_jobs.md](docs/data_engineering/03_processing_jobs.md) |
| Data storage | Iceberg on MinIO keeps every row, PostgreSQL a recent window; partitioning, compaction and z-order measured in Trino, and an index for each serving lookup                                                                                                                             | [04_data_storage.md](docs/data_engineering/04_data_storage.md) |
| Orchestration | Three Airflow DAGs linked by validated data assets, each one ingest then validate                                                                                                                                                                                                      | [05_data_pipeline_orchestration.md](docs/data_engineering/05_data_pipeline_orchestration.md) |
| Governance | DataHub catalog, each pipeline's lineage, and its checks as assertions                                                                                                                                                                                                                 | [06_data_governance.md](docs/data_engineering/06_data_governance.md) |
| Raw zone versioning | lakeFS gives the raw CSVs commits and branches: each batch run writes to its own branch and merges into `main` only after its checks, so a stopped run leaves `main` untouched                                                                                                         | [07_lakefs.md](docs/data_engineering/07_lakefs.md) |
| Integration tests | Testcontainers starts a throwaway lakeFS, and the batch run's real branch, generate, check and merge steps run against it in about a minute                                                                                                                                            | [08_testcontainers.md](docs/data_engineering/08_testcontainers.md) |
| **ML and LLM platform** |                                                                                                                                                                                                                                                                                        | |
| LLM inference platform | Qwen3 on llama.cpp behind llm-d and agentgateway: one in-cluster endpoint with a key, a model allowlist, a rate limit and PII masking on every request                                                                                                                                 | [01_llm_inference_platform.md](docs/ml_and_llm/01_llm_inference_platform.md) |
| Global model config | One kagent `ModelConfig` points every agent at the LLM gateway, so swapping the model for all agents is one change                                                                                                                                                                     | [02_global_model_config.md](docs/ml_and_llm/02_global_model_config.md) |
| Agent registry | agentregistry lists every agent and MCP server, its image, code and tools; published by CI, and it can list but never deploy                                                                                                                                                           | [03_agent_registry.md](docs/ml_and_llm/03_agent_registry.md) |
| RAG pipeline | The handbook, model cards and feature pages, chunked and embedded daily by Airflow into Iceberg and Feast's pgvector store, checked and governed                                                                                                                                       | [04_rag_pipeline.md](docs/ml_and_llm/04_rag_pipeline.md) |
| Feature store pipelines | Feast with Redis online: Gold's daily snapshots materialized incrementally, and Flink's window features pushed by a stream job                                                                                                                                                         | [05_feature_store_pipelines.md](docs/ml_and_llm/05_feature_store_pipelines.md) |
| Training pipeline | Kubeflow pipeline: Feast features, a split by date, distributed XGBoost on Kubeflow Trainer, and an MLflow version tied to the Iceberg snapshot it trained on                                                                                                                          | [06_training_pipeline.md](docs/ml_and_llm/06_training_pipeline.md) |
| ML inference service | The fraud detection model on KServe with the model inside its image, so a pod starts without MLflow or MinIO                                                                                                                                                                           | [07_ml_inference_service.md](docs/ml_and_llm/07_ml_inference_service.md) |
| Context API and agent | A FastAPI context API over the online stores, its MCP server, and the context agent with its prompt from MLflow                                                                                                                                                                        | [08_context_api_and_agent.md](docs/ml_and_llm/08_context_api_and_agent.md) |
| Risk agent | Scores a payment with the fraud detection model and cites what the handbook says to do                                                                                                                                                                                                 | [09_risk_agent.md](docs/ml_and_llm/09_risk_agent.md) |
| MCP gateway | One entry to both MCP servers: a key and tool policy per agent, rate limits, and every call counted and traced                                                                                                                                                                         | [10_mcp_gateway.md](docs/ml_and_llm/10_mcp_gateway.md) |
| A2A gateway | Every agent-to-agent call checked for who calls whom and how often                                                                                                                                                                                                                     | [11_a2a_gateway.md](docs/ml_and_llm/11_a2a_gateway.md) |
| Coordinator agent | The analysts' one entry point; asks the two specialists, each conversation in its own sandbox, reachable through the A2A gateway                                                                                                                                                       | [12_coordinator_agent.md](docs/ml_and_llm/12_coordinator_agent.md) |
| Agent fleet | Every conversation with any of the three agents in its own gVisor sandbox on Agent Substrate, restored in about 2 s from a snapshot on three shared workers                                                                                                                            | [13_agent_fleet.md](docs/ml_and_llm/13_agent_fleet.md) |
| Validation and verification | Coverage, equivalence and boundary cases, mutation testing, property tests, and a load test against an SLA fixed in advance                                                                                                                                                            | [14_validation_and_verification.md](docs/ml_and_llm/14_validation_and_verification.md) |
| CI/CD | Jenkins tests every branch and deploys each changed part of the deploy branch, credentials from Vault, agents only after their eval questions pass                                                                                                                                     | [15_ci_cd.md](docs/ml_and_llm/15_ci_cd.md) |
| External routing | NGINX in front of every UI and API: its own domain, HTTPS from a local CA, basic auth and a rate limit                                                                                                                                                                                 | [16_external_routing.md](docs/ml_and_llm/16_external_routing.md) |
| Infrastructure as code | Terraform for the network, registry, GKE and a VM; Ansible configures and seeds the VM; one command starts and ends a cloud session                                                                                                                                                    | [17_infrastructure_as_code.md](docs/ml_and_llm/17_infrastructure_as_code.md) |
| Observability | Metrics in Prometheus, logs in Elasticsearch, traces in Jaeger, all in Grafana; LLM tokens and PII catches per caller; a daily drift pipeline that retrains on drift                                                                                                                   | [18_observability.md](docs/ml_and_llm/18_observability.md) |
| A/B testing | A new model version, LLM version or cheaper agent model takes a weighted share of real traffic and is judged by rules fixed before the test                                                                                                                                            | [19_ab_testing.md](docs/ml_and_llm/19_ab_testing.md) |
| Security | Every password, key and token in one HashiCorp Vault; each reader logs in as itself and reads only its own, every read audited                                                                                                                                                         | [20_security.md](docs/ml_and_llm/20_security.md) |
| Fraud rings in a graph | Memgraph reads payments from Kafka so the risk agent can ask who shares a device; a daily Spark job turns shared devices into model inputs                                                                                                                                             | [21_memgraph.md](docs/ml_and_llm/21_memgraph.md) |
| Estimated performance | NannyML estimates the model's recall, precision and ROC AUC every day without labels; it caught v4 missing almost all fraud on data 300 times larger                                                                                                                                   | [22_nannyml.md](docs/ml_and_llm/22_nannyml.md) |

## Known limits

- **Synthetic data.** The fraud transaction is planted by a generator, so the model's score says more
  about the generator than about real fraud ([why](#about-the-models-score)). Next: a
  public fraud dataset through the same pipelines.
- **Spark without a cluster.** Each Spark task runs as `local[4]` inside the Airflow
  scheduler's container, one at a time. Next: Spark on Kubernetes.
- **One machine, no GPU.** Locally, everything runs on a single kind node, and Qwen3-4B
  runs on a MacBook's CPU, so a coordinator answer takes 100 to 450 s. Next: a GPU node
  for the model servers.
- **Early agent fleet.** Agent Substrate 0.0.9 keeps its snapshots in a single RustFS pod
  that isn't durable, runs Valkey without TLS, and has a fixed pool of three workers
  that KEDA can't scale ([13_agent_fleet.md](docs/ml_and_llm/13_agent_fleet.md#known-limits)).
- **One VM for the cloud stores.** In a cloud session, the stores, Airflow, MLflow,
  Jenkins and Vault run on one VM set up by Ansible, not on managed services. Next: Cloud
  SQL and Memorystore for the stores.

## Quick start

We'll need Docker with Compose, Java, and [`uv`](https://docs.astral.sh/uv/) (root project
targets Python 3.14). Flink, Airflow, DataHub, Feast and the ML pieces each run in their
own isolated environment, because their Python versions don't match.

```bash
uv sync --extra kafka --extra spark --extra storage

# get credentials from Vault first
./infra/vault/unseal.sh
vault login -method=userpass username=operator
. infra/vault/env.sh
docker compose up -d minio minio-bucket-init lakefs postgres postgres-schema-init kafka kafka-topic-init kafka-ui

# generate data, then build the layers
PYTHONPATH=src python -m fraudstream.generators.offline_transactions
PYTHONPATH=src python -m fraudstream.generators.streaming_transactions
PYTHONPATH=src python -m fraudstream.jobs.bronze.ingest_transactions
PYTHONPATH=src python -m fraudstream.jobs.silver.transactions
PYTHONPATH=src python -m fraudstream.jobs.gold.transactions
```

Prefer orchestration? Start Airflow and trigger `fraudstream_raw_to_bronze` at
`http://localhost:18081`. The other DAGs follow on their own.

```bash
[ -z "${AIRFLOW_PROJECT_DIR:-}" ] || ./cicd/sync_airflow.sh "$AIRFLOW_PROJECT_DIR"
docker compose --profile orchestration up --build -d \
  airflow-db airflow-init airflow-api-server airflow-dag-processor airflow-scheduler
```

Everything else has its own run instructions in the docs above: Spark and Flink
([03](docs/data_engineering/03_processing_jobs.md#run-it)), Trino
([04](docs/data_engineering/04_data_storage.md#lakehouse)), DataHub
([06](docs/data_engineering/06_data_governance.md#setting-up-datahub)), Feast ([05](docs/ml_and_llm/05_feature_store_pipelines.md)) and
the Kubernetes stack ([06](docs/ml_and_llm/06_training_pipeline.md)). Add `--retain-ui 600` or `--retain-ui forever` to any Spark
job to watch it run and keep its UI open after it finishes, for 10 minutes or until Ctrl+C, or `--flink-ui` to the
Flink job to watch it run. Stop the services with
`docker compose down`.

| Service | URL |
|---|---|
| Kafka UI | `http://localhost:18080` |
| Airflow | `http://localhost:18081` |
| Flink UI | `http://localhost:8081` |
| MinIO console | `http://localhost:19001` |
| lakeFS | `http://localhost:18000` |
| DataHub | `http://localhost:9002` |
| Inference API | `https://inference.fraudstream.localhost` (gateway password) |
| kagent UI, to ask the agents | `https://kagent.fraudstream.localhost` (gateway password) |
| Agent registry | `https://agentregistry.fraudstream.localhost` (gateway password) |
| PostgreSQL | `localhost:5432`, database `fraudstream` |

Every login is in Vault (`https://localhost:8200/ui`); `vault kv get -mount=secret platform/postgres` shows one.

## Tests

```bash
PYTHONPATH=src python -m unittest discover -s tests/unit -p 'test_*.py'
./cicd/test.sh integration    # against a real lakeFS in a throwaway container; needs Docker
```

The API suites, mutation tests and load test are covered in
[doc 14](docs/ml_and_llm/14_validation_and_verification.md), and CI runs all of them
([doc 15](docs/ml_and_llm/15_ci_cd.md)).

## Repository layout

```text
fraudstream/
├── agents/                   # Isolated Python 3.12 agent prompts for MLflow, and the A2A check
├── airflow/                  # Airflow DAGs, shared configuration, and local runtime
├── api/                      # Isolated Python 3.12 web APIs: inference and context
│   └── loadtest/             # Locust load tests and their SLA checks
├── cicd/                     # Jenkins image and its configuration, and the deploy and check scripts
├── configs/                  # Generator configs and measured Flink latency profile
├── data/                     # Local raw source/stream generator output and job JSON summaries
├── datahub/                  # Isolated DataHub runtime, contracts, lineage, and assertions
├── docs/                     # Detailed implementation documentation
│   ├── data_engineering/     # Docker, generators, Spark and Flink jobs, storage, Airflow, DataHub, lakeFS, Testcontainers
│   └── ml_and_llm/           # The ML and LLM platform: features, training, serving, agents, CI/CD, security, Memgraph, NannyML
├── feature_store/            # Isolated Python 3.12 Feast runtime, feature repo, and push job
├── flink/                    # Isolated Python 3.12 PyFlink runtime and connector location
├── images/                   # Architecture and captured UI evidence
├── infra/
│   ├── ansible/              # Playbook and roles that set up and seed the stores VM on GCP
│   ├── mlflow/               # The MLflow server image
│   ├── postgres/             # PostgreSQL schema initialization SQL
│   ├── pgvector/             # pgvector initialization SQL for the LLM layer's Postgres
│   ├── terraform/            # Terraform modules and one stack per piece of the GCP setup
│   ├── trino/                # Trino's catalogs
│   ├── vault/                # Vault: its Compose file, TLS, policies, setup and checks
│   └── session.sh            # Start, end and check a cloud session
├── k8s/                      # kind cluster bootstrap, service images, pipeline RBAC
│   ├── agents/               # kagent, the three agents, the A2A gateway, agentregistry, the agent fleet
│   ├── apis/                 # Helm values for the web APIs, and their secrets from Vault
│   ├── charts/               # One Helm chart shared by the web APIs
│   ├── gateway/              # The Kubeflow Pipelines UI behind the gateway
│   ├── gke/                  # Platform, deploy scripts and manifests for GKE
│   ├── llm/                  # llm-d, the llama.cpp model servers and the LLM gateway
│   ├── mcp/                  # The MCP servers and the MCP gateway
│   ├── models/               # KServe InferenceService for the fraud detection model, and its rollout policy
│   ├── observability/        # Prometheus, Grafana, Jaeger, ELK, dashboards, and their routes
│   ├── platform/             # Settings for the ingress, cert-manager, metrics-server, and KServe
│   ├── rbac/                 # Lets the training pipeline start Kubeflow Trainer jobs
│   ├── secrets/              # External Secrets and Vault's token reviewer
│   └── smoke/                # Checks for ingress, HTTPS, KEDA, and Knative
├── mcp_servers/              # Isolated Python 3.12 MCP servers: fraud-context and fraud-risk
├── ml/                       # Isolated Python 3.12 training runtime, notebook, and saved model
├── monitoring/               # Isolated Python 3.12 drift check, retrain trigger, and canary rollout
├── pipelines/                # Isolated Python 3.12 Kubeflow Pipelines definition and submitter
├── rag/                      # Isolated Python 3.12 RAG pipeline, handbook, Feast project, golden questions
├── reports/                  # Generated human-readable reports and load test results
├── serving/                  # Isolated Python 3.12 predictor that serves the fraud detection model on KServe
├── src/fraudstream/          # Python source code
│   ├── generators/           # Offline and streaming generators
│   ├── jobs/                 # Spark, Flink, and shared MinIO/PostgreSQL warehouse helpers
│   ├── orchestration/        # Reusable Airflow validation functions
│   ├── producers/            # Kafka replay producer
│   └── reports/              # Data-quality report generator
├── tests/
│   ├── unit/                 # Unit tests
│   └── integration/          # Tests against real services in throwaway containers
├── docker-compose.yml        # Every local service; Vault's own file is included
├── Jenkinsfile               # The CI/CD pipeline
├── main.py
├── pyproject.toml
└── uv.lock
```

Generated data is reproducible output. Change the generator or its config and
regenerate instead of editing partitions manually.
