# FraudStream

**An end-to-end fraud detection platform that is deployed on cloud (GCP).** Messy batch and
streaming transactions go in. A tested, autoscaled, CI/CD-deployed fraud detection model comes
out, with data quality, lineage and event-time correctness kept intact along the way.

A fraud detection model is only as good as the pipelines feeding it. Real transaction data has
late records, duplicates, schema changes, spikes and skew, so this project generates
those problems on purpose and builds the whole MLOps loop around handling them.

## Contents

- [At a glance](#at-a-glance)
- [Highlights](#highlights)
- [How it fits together](#how-it-fits-together): the two platforms, and the CI/CD pipeline
- [What's inside](#whats-inside): every part, with its doc
- [Novel ideas](#novel-ideas)
- [Quick start](#quick-start)
- [Tests](#tests)
- [Repository layout](#repository-layout)

## At a glance

| Area | Result |
|---|---|
| Raw zone | a stopped run left **730 of 730** files on `main` in lakeFS; the same stop deleted 726 of them before |
| Spark | Silver sort **17x faster** per task (665 s → 39 s) with AQE and 800 shuffle partitions; an hour-long skewed join task cut to 28 s |
| Flink | job graph cut **80%** (30 → 6 vertices) by operator chaining |
| Fraud detection model | test PR-AUC **1.77x** the fraud base rate, on a time-ordered split |
| Serving | p95 **280 ms**, p99 **390 ms**, **0 of 15,000** failed at 50 req/s over HTTPS |
| Releases | **2,000 of 2,000** requests served through a failed release and its rollback |
| Canary | a new model version promoted from 20% to 100% in **41 minutes** |
| Tests | **100%** line and branch coverage on the APIs, **86.2%** mutation score |
| LLM serving | time to first token **2.5x faster** (13.0 → 5.1 s); **4x** with llm-d's cache-aware routing |
| RAG | **12 of 12** golden questions find their page |
| Agents | **6 of 6** eval questions answered with citations; a conversation starts in **2.06 s** |
| Cloud | the serving path on GKE for about **$0.20 an hour**, up and down in one command |
| Secrets | **21** in Vault, **0** in the repository |

## Highlights

- **One lakehouse, two engines.** Spark (batch) and Flink (streaming) write to the same
  Iceberg catalog on MinIO, and Trino queries both. A fraud label that arrives weeks late
  joins the exact streaming features from that moment with a single query.
- **Event-time streaming done properly.** Flink dedupes, windows and handles late data
  using a watermark calibrated from measured p95 delay, not a guess.
- **Point-in-time-safe features.** Eight explicit leakage rules, and a Feast store (Redis
  online, Iceberg offline) so training and serving see the same features.
- **A raw zone with commits and branches.** The raw CSVs sit in a lakeFS repository. Each
  batch run writes to its own branch and reaches `main` only after its checks pass, so a
  stopped run can't touch the data everything else is built from.
- **Real orchestration and governance.** Asset-driven Airflow DAGs with validation gates
  that stop bad data early. DataHub shows lineage, contracts and quality results.
- **Reproducible ML.** Distributed XGBoost on Kubeflow. Every model in MLflow is linked to
  the Iceberg snapshot of the exact rows it trained on.
- **Production-style serving.** KServe with the model inside its image, an inference API
  and a drift API on Kubernetes, with KEDA autoscaling and automatic Helm rollback.
- **A real front door.** Every API sits behind an NGINX gateway with its own domain,
  HTTPS from a local CA, basic auth and a per-client rate limit. CI checks the HTTPS
  redirect and the login after each deploy and rolls back an API left open.
- **One vault for every secret.** HashiCorp Vault holds every password, key and token, and
  nothing in the repository does. Each reader logs in as itself and reads only its own
  entries, and every read is in the audit log.
- **Cloud in one command.** Terraform and Ansible bring the serving path up on GKE and
  take it down again, with a budget and a leftover check so a forgotten session can't
  run up a bill. A payment scored in the cloud matches the laptop to the last decimal.
- **Watched, not guessed.** Every payment leaves a trace, a log line and a count. A daily
  pipeline checks the model's inputs against its training data without waiting for
  labels, and starts retraining when they move.
- **Never swapped blind.** A new model version takes a share of real traffic next to the
  served one. A Jenkins job steps it up, rolls it back when it is unhealthy, and stops
  for a person when it behaves differently. Every step is a commit.
- **Tested with numbers.** 100% line and branch coverage on both APIs, 86% mutation score,
  property-based tests, and a load test judged against an SLA fixed in advance.
- **CI/CD.** Jenkins tests every branch and deploys the deploy branch, the MCP servers and
  the agents included. Every image is tagged with its commit, and an agent's prompt
  reaches production only after its eval questions pass.
- **Measured, not claimed.** Spark AQE and Flink chaining experiments are captured from
  the runtime UIs, with before and after numbers.

## How it fits together

### The data and ML platform

![FraudStream architecture](images/architecture/data-and-ml-platform.svg)

A payment's way to a score is **P**; everything else feeds it,
watches it or ships it.

| Flow | What moves |
|---|---|
| **B** batch | the offline CSVs, committed in lakeFS on MinIO, through Spark's bronze, silver and gold: every row into Iceberg on MinIO (B1), and a copy of each table saved to PostgreSQL for quick SQL (B2) |
| **S** streaming | live events through Kafka and Flink: clean transactions, 5-minute features and late events, each to its own topic |
| **O** orchestration | the engineer starts DP1 and the replay producer; each DAG's last check starts the next one. Airflow only starts work: the Spark jobs, Feast's materialize, the drift job and retraining. No data passes through it. There is no Spark cluster: each Spark task starts its own `local[4]` session in the Airflow scheduler's container, and a 1-slot pool runs one at a time |
| **G** governance | PostgreSQL's schemas (G1) and each DAG's lineage and checks (G2), published to DataHub by `datahub/scripts/publish.sh` |
| **I** inspection | an engineer's SQL on PostgreSQL and Trino |
| **F** features | offline features from Iceberg, materialized into Redis; window features pushed online |
| **T** training | point-in-time features to distributed training on Kubeflow, the model registered in MLflow |
| **P** payment | one payment through the gateway, its online features, a score from the model, then the drift check |
| **M** monitoring | the drift job's PSI; metrics, logs and traces into Prometheus, Elasticsearch and Jaeger, all three read by Grafana |
| **A** A/B testing | a new model version's share of traffic, set and promoted |
| **D** delivery | a push, tested, built and deployed by Jenkins |
| **K** cloud | `infra/session.sh` brings it all up on Google Cloud: Terraform builds the network, the registry, a GKE cluster and the platform VM; Ansible makes the VM the local Compose stack, seeded from local data; GKE runs the APIs, the model and Kubeflow, and reaches the VM's stores by their local names |
| **V** security | every secret from Vault on the platform VM; External Secrets copies each one into the GKE namespace that reads it: NGINX, the Inference API, Grafana and Kubeflow |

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
    Note over F: up to 40 min late → the window is corrected<br/>later → financial_transactions_late, never dropped
    F->>I: every clean event, late ones included
    I->>T: point-in-time join
    Note over I,T: history ends the day before the payment<br/>8 leakage rules, split by time
    A->>R: the payment's features
    Note over A: a value counts only if it was true before the payment<br/>and is younger than its TTL: 31 or 91 days, 1 h for streams
    A->>A: the same 51 features the model trained on
```

Late data is corrected, not lost. Training never sees the future. Serving never uses a
value training would have thrown away: the online store once held values 99 and 136
days old, and the API refuses them.

### The LLM platform

![FraudStream LLM platform](images/architecture/llm-platform.svg)

The ML layer decides; the LLM layer explains. The fraud detection model scores every
payment, and nothing in the LLM layer can change that score. An analyst asks the
coordinator why a payment was flagged. The sandboxed coordinator asks two sandboxed specialists,
and they answer from the same features and the same model, through MCP tools.

| Flow | What moves |
|---|---|
| **Q** question | the analyst's question to the coordinator, then through the A2A gateway to a specialist, each one a sandboxed actor under gVisor, restored for this conversation |
| **L** LLM | the coordinator's chat completions on every question, then each specialist's when the coordinator asks it, through the LLM gateway and llm-d to Qwen3 on llama.cpp |
| **M** MCP tools | a specialist's tool calls through the MCP gateway to the servers, the APIs and the stores |
| **R** RAG | the handbook, model cards and feature pages, chunked and embedded into Iceberg and pgvector by a job Airflow starts daily |
| **D** delivery | an agent's prompt and manifest, deployed only when its eval questions pass |
| **O** observability | the gateways' metrics and traces, the Data APIs' logs, and the dashboards on them |
| **V** security | every key from Vault on the platform VM, copied into its namespace on GKE by External Secrets |
| **K** cloud | the same session on Google Cloud: the gateways, agents, LLMs and Data APIs on GKE; Airflow, the stores, MLflow, Jenkins and Vault on the platform VM |

### From a push to production

```mermaid
flowchart TB
    DEV(["engineer"]) -- "1 · git push" --> GH[("GitHub")]
    GH -- "2 · run<br/>by webhook" --> TEST["<b>Test</b><br/>11 suites in parallel<br/>on every branch"]
    TEST -- "3" --> GATE{"deploy<br/>branch?"}
    GATE -- "no" --> STOP(["tested only"])
    GATE -- "4 · yes" --> APIS

    subgraph DEPLOY["Jenkins deploys, in order · each part only when its files changed"]
        APIS["<b>Web APIs</b> ×3<br/>build · helm upgrade<br/>new version and gateway checked, or rolled back"]
        MODEL["<b>Model server</b><br/>the model inside its image · split checked"]
        TRAIN["<b>Training pipeline</b><br/>a new Kubeflow version"]
        AIR["<b>Airflow pipelines · stream push job</b><br/>synced · DAGs import · still running"]
        RAG["<b>RAG pipeline</b><br/>handbook to MinIO · one run, golden questions"]
        MCP["<b>MCP servers</b><br/>installed · tools checked"]
        AG["<b>Agents</b> ×3<br/>prompt as candidate · eval questions pass,<br/>then production and agentregistry, or rolled back"]
        APIS --> MODEL --> TRAIN --> AIR --> RAG --> MCP --> AG
    end

    MODEL -- "5 · a new canary" --> RO["<b>Model rollout job</b><br/>20 → 40 → 60 → 80%<br/>promote · roll back · hold"]
    RO -. "6 · each step a commit" .-> GH
    VA[("Vault")] -. "credentials at each use" .-> DEPLOY

    DEV -. "a cloud demo, by hand" .-> SES
    subgraph CLOUD["Cloud session"]
        direction LR
        SES["session.sh up"] --> TF["Terraform<br/>network · registry<br/>GKE · VM"] --> ANS["Ansible<br/>stores VM,<br/>seeded"] --> GKE["GKE deploy<br/>model and<br/>two APIs"]
    end

    classDef key fill:#1d4ed8,stroke:#1e3a8a,stroke-width:2px,color:#ffffff
    classDef store fill:#0f766e,stroke:#134e4a,color:#ffffff
    classDef llm fill:#f3e8ff,stroke:#7c3aed,color:#0f172a
    class TEST,RO key
    class GH,VA store
    class RAG,MCP,AG llm
```

1. **Push.** Every branch is pushed to GitHub.
2. **Run.** GitHub's webhook starts Jenkins on every push.
3. **Test.** All 11 test suites run in parallel, on every branch.
4. **Deploy.** On the deploy branch, `main`, each part deploys only when its own files changed, and
   checks itself after. An API answers with the new version and passes the gateway check,
   or Helm rolls it back. An agent's prompt reaches production only when its eval
   questions pass. The MCP servers go before the agents that use them.
5. **Canary.** A new model version starts the rollout job.
6. **Rollout.** It steps the canary up while it behaves like production, and commits each
   step, so Git always says what the cluster serves.

The purple stages deploy the LLM platform. Jenkins reads every credential from Vault at
the moment a step uses it. The cloud session is started by hand, when a demo is due:
Terraform, then Ansible, then the GKE deploy ([17](docs/ml_and_llm/17_infrastructure_as_code.md)).

## What's inside

| Area | What it does | Docs                                                                                                                                                                                      |
|---|---|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **Data engineering** | | |
| Docker | The batch image in two slim stages with locked dependencies and a non-root user: 13.2 GB → 1.55 GB on disk | [01_docker.md](docs/data_engineering/01_docker.md) |
| Data generation | 663 million offline rows (115 GB of CSV in MinIO) and 512,500 stream events, with skew, schema change, duplicates, late and out-of-order data planted on purpose | [02_data_generator.md](docs/data_engineering/02_data_generator.md) |
| Processing jobs | Spark takes the batch data from Bronze to Silver to Gold, with point-in-time features and labels; Flink dedupes the stream into five-minute windows with a measured watermark. Skew, spill, schema change, duplicates and late events are each handled and measured against a baseline | [03_processing_jobs.md](docs/data_engineering/03_processing_jobs.md) |
| Data storage | Iceberg on MinIO keeps every row, PostgreSQL a recent window; partitioning, compaction and z-order measured in Trino, and an index for each serving lookup | [04_data_storage.md](docs/data_engineering/04_data_storage.md) |
| Orchestration | Three Airflow DAGs linked by validated data assets, each one ingest then validate | [05_data_pipeline_orchestration.md](docs/data_engineering/05_data_pipeline_orchestration.md) |
| Governance | DataHub catalog, each pipeline's lineage, and its checks as assertions | [06_data_governance.md](docs/data_engineering/06_data_governance.md) |
| Raw zone versioning | lakeFS gives the raw CSVs commits and branches: each batch run writes to its own branch and merges into `main` only after its checks, so a stopped run leaves `main` whole | [07_lakefs.md](docs/data_engineering/07_lakefs.md) |
| Integration tests | Testcontainers starts a throwaway lakeFS, and the batch run's real branch, generate, check and merge steps run against it in about a minute | [08_testcontainers.md](docs/data_engineering/08_testcontainers.md) |
| **ML and LLM platform** | | |
| LLM inference platform | Qwen3 on llama.cpp behind llm-d and agentgateway: one in-cluster endpoint with a key, a model allowlist, a rate limit and PII masking on every request | [01_llm_inference_platform.md](docs/ml_and_llm/01_llm_inference_platform.md) |
| Global model config | One kagent `ModelConfig` points every agent at the LLM gateway, so swapping the model for all agents is one change | [02_global_model_config.md](docs/ml_and_llm/02_global_model_config.md) |
| Agent registry | agentregistry lists every agent and MCP server, its image, code and tools; published by CI, and it can list but never deploy | [03_agent_registry.md](docs/ml_and_llm/03_agent_registry.md) |
| RAG pipeline | The handbook, model cards and feature pages, chunked and embedded daily by Airflow into Iceberg and Feast's pgvector store, checked and governed | [04_rag_pipeline.md](docs/ml_and_llm/04_rag_pipeline.md) |
| Feature store pipelines | Feast with Redis online: Gold's daily snapshots materialized incrementally, and Flink's window features pushed by a stream job | [05_feature_store_pipelines.md](docs/ml_and_llm/05_feature_store_pipelines.md) |
| Training pipeline | Kubeflow pipeline: Feast features, a split by date, distributed XGBoost on Kubeflow Trainer, and an MLflow version tied to the Iceberg snapshot it trained on | [06_training_pipeline.md](docs/ml_and_llm/06_training_pipeline.md) |
| ML inference service | The fraud detection model on KServe with the model inside its image, so a pod starts without MLflow or MinIO | [07_ml_inference_service.md](docs/ml_and_llm/07_ml_inference_service.md) |
| Context API and agent | A FastAPI context API over the online stores, its MCP server, and the context agent with its prompt from MLflow | [08_context_api_and_agent.md](docs/ml_and_llm/08_context_api_and_agent.md) |
| Risk agent | Scores a payment with the fraud detection model and cites what the handbook says to do | [09_risk_agent.md](docs/ml_and_llm/09_risk_agent.md) |
| MCP gateway | One entry to both MCP servers: a key and tool policy per agent, rate limits, and every call counted and traced | [10_mcp_gateway.md](docs/ml_and_llm/10_mcp_gateway.md) |
| A2A gateway | Every agent-to-agent call checked for who calls whom and how often | [11_a2a_gateway.md](docs/ml_and_llm/11_a2a_gateway.md) |
| Coordinator agent | The analysts' one entry point; asks the two specialists, each conversation in its own sandbox, reachable through the A2A gateway | [12_coordinator_agent.md](docs/ml_and_llm/12_coordinator_agent.md) |
| Agent fleet | Every conversation with any of the three agents in its own gVisor sandbox on Agent Substrate, restored in about 2 s from a snapshot on three shared workers | [13_agent_fleet.md](docs/ml_and_llm/13_agent_fleet.md) |
| Validation and verification | Coverage, equivalence and boundary cases, mutation testing, property tests, and a load test against an SLA fixed in advance | [14_validation_and_verification.md](docs/ml_and_llm/14_validation_and_verification.md) |
| CI/CD | Jenkins tests every branch and deploys each changed part of the deploy branch, credentials from Vault, agents only after their eval questions pass | [15_ci_cd.md](docs/ml_and_llm/15_ci_cd.md) |
| External routing | NGINX in front of every UI and API: its own domain, HTTPS from a local CA, basic auth and a rate limit | [16_external_routing.md](docs/ml_and_llm/16_external_routing.md) |
| Infrastructure as code | Terraform for the network, registry, GKE and a VM; Ansible configures and seeds the VM; one command starts and ends a cloud session | [17_infrastructure_as_code.md](docs/ml_and_llm/17_infrastructure_as_code.md) |
| Observability | Metrics in Prometheus, logs in Elasticsearch, traces in Jaeger, all in Grafana; LLM tokens and PII catches per caller; a daily drift pipeline that retrains on drift | [18_observability.md](docs/ml_and_llm/18_observability.md) |
| A/B testing | A new model version, LLM version or cheaper agent model takes a weighted share of real traffic and is judged by rules fixed before the test | [19_ab_testing.md](docs/ml_and_llm/19_ab_testing.md) |
| Security | Every password, key and token in one HashiCorp Vault; each reader logs in as itself and reads only its own, every read audited | [20_security.md](docs/ml_and_llm/20_security.md) |
| Fraud rings in a graph | Memgraph reads payments from Kafka so the risk agent can ask who shares a device; a daily Spark job turns shared devices into model inputs | [21_memgraph.md](docs/ml_and_llm/21_memgraph.md) |
| Estimated performance | NannyML estimates the model's recall, precision and ROC AUC every day without labels; it caught v4 missing almost all fraud on data 300 times larger | [22_nannyml.md](docs/ml_and_llm/22_nannyml.md) |

## Novel ideas

Two technologies the platform didn't have, each aimed at a weakness measured on the
running platform:

- **A graph database finds fraud rings**
  ([21_memgraph.md](docs/ml_and_llm/21_memgraph.md)). Ten shared devices carry 28.6% of all
  fraud, and a payment on one is 25 times as likely to be fraud. The model never sees a
  device, so it catches only 15% of that fraud. Memgraph, reading from Kafka, shows who
  shares a device to the risk agent, and a daily Spark job turns shared devices and IPs
  into ring features for the model.
- **Performance estimated before the labels arrive**
  ([22_nannyml.md](docs/ml_and_llm/22_nannyml.md)). Fraud is confirmed weeks late, so real
  recall is always weeks late. NannyML estimates it daily from the model's own scores.
  On data that grew about 300 times, it showed version 4's recall falling from 28% to an
  estimated 1%, while PSI flagged the same 25 count inputs.

## Quick start

You need Docker with Compose, Java, and [`uv`](https://docs.astral.sh/uv/) (root project
targets Python 3.14). Flink, Airflow, DataHub, Feast and the ML pieces each run in their
own isolated environment, because their Python versions don't match.

```bash
uv sync --extra kafka --extra spark --extra storage

# infrastructure: Vault first, then everything else with its passwords from Vault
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
| Drift detection API | `https://drift-detection.fraudstream.localhost` (gateway password) |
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
├── api/                      # Isolated Python 3.12 web APIs: inference, drift detection, context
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