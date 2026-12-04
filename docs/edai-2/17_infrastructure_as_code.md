# Infrastructure as Code

The whole platform runs on Google Cloud. One script brings it up, and the same script pauses it
or takes it all down. Terraform builds the network, the image registry, a GKE cluster and one VM.
Ansible turns that VM into the local Compose stack, seeded with the local data. The GKE install
then runs the same Kubernetes installers kind uses. One public IP serves everything, behind NGINX.

```mermaid
flowchart LR
    ENG(["engineer<br/>infra/session.sh"])
    USER(["browser · client"])

    subgraph GCP["Google Cloud · us-central1"]
        IP(("gateway IP<br/>static"))
        AR[("Artifact Registry<br/>6 images")]
        GCS[("GCS<br/>Terraform state · models")]
        subgraph VPC["VPC fraudstream · nodes 10.10.0.0/20 · pods 10.20.0.0/16"]
            subgraph GKE["GKE · 2 × e2-highmem-2"]
                NG["<b>NGINX gateway</b><br/>HTTPS · login · rate limit"]
                APPS["APIs · fraud detection model<br/>agents · LLMs"]
                ES["External Secrets"]
            end
            VM["<b>platform VM</b> · e2-highmem-4<br/>Postgres · Redis · MinIO · Kafka · Vault<br/>MLflow · Airflow · Jenkins · DataHub · lakeFS"]
        end
    end

    ENG -- "1 · Terraform" --> GCP
    ENG -- "2 · Ansible, over SSH" --> VM
    ENG -- "3 · k8s/gke/up.sh" --> GKE
    USER -- "https://*.IP.sslip.io" --> IP --> NG
    NG -- "APIs" --> APPS
    NG -- "UIs" --> VM
    APPS -- "stores, by their local names" --> VM
    ES -- "secrets" --> VM
    VM -- "Jenkins pushes and deploys" --> AR
    AR -- "images" --> APPS

    classDef key fill:#1d4ed8,stroke:#1e3a8a,stroke-width:2px,color:#ffffff
    class NG,VM key
```

| Runs on | What | Why there |
|---|---|---|
| GKE | the APIs, KServe with the fraud detection model, the agents, the LLMs, the observability stack | the same manifests and installers as on kind |
| the platform VM | the local `docker-compose.yml` with [`docker-compose.cloud.yml`](../../docker-compose.cloud.yml) on top | the stores keep their data on one disk, and the data jobs run as they do locally |
| Google's services | the registry, the state and model buckets, the gateway IP | nothing to run |

## Terraform: one stack per piece

Each piece is its own stack under [`infra/terraform/envs/dev/`](../../infra/terraform/envs/dev/),
built from a module under [`infra/terraform/modules/`](../../infra/terraform/modules/). Each
stack has its own state, so destroying the cluster can never touch the network.

| Stack | Builds | Code | 
|---|---|---|
| `bootstrap` | the APIs, the state bucket, a $250 monthly budget with alerts at 50%, 90% and 100% | [`dev/bootstrap/main.tf:19`](../../infra/terraform/envs/dev/bootstrap/main.tf#L19), [`dev/bootstrap/main.tf:39`](../../infra/terraform/envs/dev/bootstrap/main.tf#L39) |
| `registry` | Artifact Registry: keeps each image's 5 latest versions, deletes anything older than 30 days | [`modules/registry/main.tf:3`](../../infra/terraform/modules/registry/main.tf#L3) | always |
| `network` | the VPC, one subnet with ranges for pods and services, the gateway's static IP | [`modules/network/main.tf:6`](../../infra/terraform/modules/network/main.tf#L6), [`dev/network/main.tf:11`](../../infra/terraform/envs/dev/network/main.tf#L11) |
| `gke` | a zonal cluster and a node pool of 2 × e2-highmem-2 | [`modules/gke/main.tf:16`](../../infra/terraform/modules/gke/main.tf#L16), [`modules/gke/main.tf:56`](../../infra/terraform/modules/gke/main.tf#L56), [`dev/gke/main.tf:18`](../../infra/terraform/envs/dev/gke/main.tf#L18) |
| `platform-vm` | the e2-highmem-4 VM with a 200 GB disk, its two firewall rules, the model bucket, Jenkins's rights to push and deploy | [`dev/platform-vm/main.tf:9`](../../infra/terraform/envs/dev/platform-vm/main.tf#L9), [`modules/vm/main.tf:13`](../../infra/terraform/modules/vm/main.tf#L13), [`dev/platform-vm/main.tf:34`](../../infra/terraform/envs/dev/platform-vm/main.tf#L34) |

- **State lives in a GCS bucket**, with one folder and one lock per stack
  ([`dev/gke/versions.tf:9`](../../infra/terraform/envs/dev/gke/versions.tf#L9)). Two runs can
  never change the same stack at once.
- **Stacks read each other's outputs** through `terraform_remote_state`; no values are copied
  between them ([`dev/gke/main.tf:1`](../../infra/terraform/envs/dev/gke/main.tf#L1)).
- **[`infra/terraform/tf.sh`](../../infra/terraform/tf.sh) runs one stack** with the settings from
  `.env`. It opens SSH only to the engineer's current IP
  ([`terraform/tf.sh:23`](../../infra/terraform/tf.sh#L23)).

The state bucket holds one folder per stack:

![Terraform state, one folder per stack](../../images/iac/01-terraform-state-per-stack.pn
![The state bucket and the model bucket, both private](../../images/iac/02-state-and-model-buckets.png)

### The network

Everything sits in one subnet. The nodes and the VM take addresses from 10.10.0.0/20, pods from
10.20.0.0/16 and Services from 10.30.0.0/20
([`dev/network/main.tf:5`](../../infra/terraform/envs/dev/network/main.tf#L5)). A pod reaches the
VM's internal IP directly, without NAT:

![The fraudstream VPC and its subnet](../../images/iac/03-vpc-subnet.png)

The gateway's IP is a static address. NGINX's load balancer takes it, and every hostname is
built from it, like `inference.34.136.200.127.sslip.io`. The other addresses are the VM and the
nodes:

![The gateway's static IP, labeled managed-by terraform](../../images/iac/04-gateway-static-ip.png)

The VM accepts two kinds of traffic:
- **SSH**, only from the engineer's IP ([`modules/vm/main.tf:46`](../../infra/terraform/modules/vm/main.tf#L46)).
- **The store and UI ports**, only from the subnet and the pod range ([`modules/vm/main.tf:59`](../../infra/terraform/modules/vm/main.tf#L59), ports at [`dev/platform-vm/main.tf:27`](../../infra/terraform/envs/dev/platform-vm/main.tf#L27)).

Nothing else on the VM is reachable from the internet. The `k8s-` rules are the ones GKE makes
for NGINX's load balancer

![The VPC's firewall rules](../../images/iac/05-firewall-rules.png)

Jenkins builds the images and pushes them to the registry. GKE pulls them from there:

![Artifact Registry with the platform's six images](../../images/iac/06-artifact-registry-images.png)

## The platform VM: Ansible, in roles

[`infra/ansible/site.yml`](../../infra/ansible/site.yml) waits for SSH, then runs six roles in
order ([`ansible/site.yml:11`](../../infra/ansible/site.yml#L11)). The VM's IP changes every
session, so the inventory reads it from the platform-vm stack's outputs
([`inventory/terraform.py`](../../infra/ansible/inventory/terraform.py)).

| Role | Does | Code |
|---|---|---|
| `common` | base packages. Refuses a checkout with uncommitted changes, then ships the repo at `HEAD` and writes the cloud settings to `.env` | [`common/tasks/main.yml:30`](../../infra/ansible/roles/common/tasks/main.yml#L30), [`:38`](../../infra/ansible/roles/common/tasks/main.yml#L38), [`:51`](../../infra/ansible/roles/common/tasks/main.yml#L51) |
| `docker` | Docker Engine and Compose | [`docker/tasks/main.yml`](../../infra/ansible/roles/docker/tasks/main.yml) |
| `vault` | Vault, restored from the local snapshot and unsealed. After a restart it unseals Vault again | [`vault/tasks/main.yml:47`](../../infra/ansible/roles/vault/tasks/main.yml#L47), [`:81`](../../infra/ansible/roles/vault/tasks/main.yml#L81) |
| `platform` | the whole Compose stack, with its passwords read from that Vault | [`platform/tasks/main.yml:28`](../../infra/ansible/roles/platform/tasks/main.yml#L28) |
| `datahub` | DataHub's quickstart | [`datahub/tasks/main.yml`](../../infra/ansible/roles/datahub/tasks/main.yml) |
| `seed` | checks what is already loaded, then loads only what is missing: the Feast registry, MLflow's database, the RAG index, Redis's features, the model files | [`seed/tasks/main.yml:7`](../../infra/ansible/roles/seed/tasks/main.yml#L7), [`:57`](../../infra/ansible/roles/seed/tasks/main.yml#L57) |

[`docker-compose.cloud.yml`](../../docker-compose.cloud.yml) is the only difference from the
local stack:
- every port binds to the VM's internal IP, never to 0.0.0.0;
- Airflow gets the gateway's URLs;
- MLflow accepts the gateway's hostname
  ([`docker-compose.cloud.yml:36`](../../docker-compose.cloud.yml#L36)).

![The platform VM and the two GKE nodes](../../images/iac/07-compute-instances.png)

![The Compose stack on the platform VM, every store healthy](../../images/iac/08-platform-vm-containers.png)

## GKE: the same installers as kind

[`k8s/gke/up.sh`](../../k8s/gke/up.sh) runs the same scripts that build the local kind cluster.
[`k8s/gke/env.sh`](../../k8s/gke/env.sh) reads the cluster, the gateway IP, the registry and the
VM's address from Terraform's outputs. From these it sets the domain, `<gateway IP>.sslip.io`
([`gke/env.sh:17`](../../k8s/gke/env.sh#L17)). The steps are:

1. **A tunnel to the VM's Vault** ([`gke/up.sh:13`](../../k8s/gke/up.sh#L13)), so the cluster's
   keys go into the Vault the cluster reads.
2. **The VM's stores, under the names pods use**
   ([`gke/up.sh:26`](../../k8s/gke/up.sh#L26)). [`k8s/gke/vm_services.sh`](../../k8s/gke/vm_services.sh)
   gives each store a Service without a selector, plus an EndpointSlice pointing at the VM's IP.
   A pod still connects to `postgres:5432` or `mlflow:5000`, as it does on kind
   ([`gke/vm_services.sh:20`](../../k8s/gke/vm_services.sh#L20)).
3. **The platform**: cert-manager, External Secrets, KEDA, Knative, Kourier, KServe and NGINX
   ([`k8s/bootstrap.sh`](../../k8s/bootstrap.sh)), then observability and the LLMs
   ([`gke/up.sh:33`](../../k8s/gke/up.sh#L33)).
4. **The VM's UIs behind the gateway** ([`gke/up.sh:37`](../../k8s/gke/up.sh#L37)).
5. **The agent platform** ([`gke/up.sh:43`](../../k8s/gke/up.sh#L43)). Jenkins's first
   `DEPLOY_ALL` build then deploys the APIs, the MCP servers and the agents.

The cluster has two nodes with 4 vCPU between them for about 100 pods. So on GKE,
[`k8s/cluster.sh:40`](../../k8s/cluster.sh#L40) trims each installer's CPU and memory requests
to what [`k8s/gke/requests/`](../../k8s/gke/requests/) sets. The two nodes run at about 1.7 of
their 1.93 allocatable CPU:

![The GKE cluster, created by Terraform](../../images/iac/09-gke-cluster.png)

![The node pool: two e2-highmem-2 nodes, nearly all their CPU requested](../../images/iac/10-gke-node-pool.png)

![The cluster's workloads, every one OK](../../images/iac/11-gke-workloads.png)

All 107 pods are running across the two nodes, each with an address from the pod range:

![Every pod on GKE, in k9s](../../images/iac/12-gke-pods.png)

No password is written into the cluster. Each namespace has its own ClusterSecretStore, which
can read only that namespace's paths in the VM's Vault
([`k8s/apis/secrets.yaml:8`](../../k8s/apis/secrets.yaml#L8)). Every secret is synced:

![Every ExternalSecret synced from the VM's Vault](../../images/iac/13-external-secrets-synced.png)

The LLMs run on the cluster: Qwen3-4B, Qwen3-1.7B and their routers behind the LLM gateway
([`k8s/llm/install.sh:36`](../../k8s/llm/install.sh#L36)):

![The LLM pods on GKE](../../images/iac/14-llm-pods.png)

The four agents run sandboxed under Agent Substrate
([`k8s/agents/install.sh`](../../k8s/agents/install.sh)):

![The four sandboxed agents, ready and accepted](../../images/iac/15-sandboxed-agents.png)

## The gateway: one IP for everything

NGINX's Service is a LoadBalancer on the static IP
([`k8s/bootstrap.sh:113`](../../k8s/bootstrap.sh#L113)), so Google makes one network load
balancer for ports 80 and 443. The traffic policy is `Local`
([`gke/nginx-ingress-values.yaml:15`](../../k8s/gke/nginx-ingress-values.yaml#L15)). Only the
node that runs NGINX passes the health check, so the red mark on the other node is expected.
NGINX sees the client's real IP, which the rate limit needs:

![The gateway's load balancer on 34.136.200.127, ports 80 to 443](../../images/iac/16-gateway-load-balancer.png)

Every Ingress gets the same hostname pattern, `<name>.<gateway IP>.sslip.io`. sslip.io resolves
that name back to the IP inside it, so no DNS needs managing. Each Ingress also gets a
certificate from the cluster's own CA:

![The Ingresses in fraudstream-apis, all on the gateway IP](../../images/iac/17-gateway-ingresses.png)

The VM's UIs reach NGINX the same way the stores reach pods. Each is mapped into
`fraudstream-apis` with its host port ([`gke/vm_services.sh:34`](../../k8s/gke/vm_services.sh#L34)),
and gets an Ingress in [`k8s/gke/vm-ingress.yaml`](../../k8s/gke/vm-ingress.yaml).
- **UIs without a login of their own** sit behind the gateway login.
- **UIs with their own login** keep only that one. A second browser login on the same site
  makes the browser forget the first.

| UI | Login | Ingress |
|---|---|---|
| Airflow, MLflow, Kafka UI, Memgraph Lab | the gateway's | [`gke/vm-ingress.yaml:14`](../../k8s/gke/vm-ingress.yaml#L14) |
| Jenkins, DataHub, MinIO, lakeFS | their own | [`gke/vm-ingress.yaml:42`](../../k8s/gke/vm-ingress.yaml#L42) |

Airflow on the VM, through the gateway. The stack runs no triggerer, so that one health check is red:

![Airflow through the gateway](../../images/iac/18-airflow-on-gcp.png)

Jenkins on the VM. It builds from GitHub, pushes to Artifact Registry and deploys to GKE with
the token from [`cicd/jenkins/kubeconfig.sh`](../../cicd/jenkins/kubeconfig.sh):

![Jenkins through the gateway](../../images/iac/19-jenkins-on-gcp.png)

![MLflow through the gateway, with the experiments seeded from local](../../images/iac/20-mlflow-on-gcp.png)

![DataHub through the gateway: the RAG index's lineage](../../images/iac/21-datahub-lineage-on-gcp.png)

![The MinIO console through the gateway](../../images/iac/22-minio-on-gcp.png)

![Kafka UI through the gateway](../../images/iac/23-kafka-ui-on-gcp.png)

## One command per session

[`infra/session.sh`](../../infra/session.sh) runs the steps in order and checks what is left
afterwards.

| Command | Does | Code |
|---|---|---|
| `up` | every stack, then Ansible, then the VM's Vault brought up to date, then the GKE install, then a fresh token for Jenkins | [`infra/session.sh:28`](../../infra/session.sh#L28) |
| `pause` | releases the load balancer, empties the nodes and sets the pool to 0, stops the VM. Keeps the disks and the IP | [`infra/session.sh:53`](../../infra/session.sh#L53) |
| `resume` | starts the VM, reads its new IP, runs Ansible again, brings the VM's Vault up to date, brings the nodes back and runs the GKE install again | [`infra/session.sh:65`](../../infra/session.sh#L65) |
| `down` | destroys the VM, the cluster, the disks GKE's volumes leave, GKE's leftover firewall rules, then the network and its IP | [`infra/session.sh:82`](../../infra/session.sh#L82) |
| `leftovers` | lists anything still billing by the hour, and fails if it finds any | [`infra/session.sh:103`](../../infra/session.sh#L103) |

A pause is Terraform too, not a manual change. One variable takes the pool to 0 nodes and stops
the VM ([`dev/gke/main.tf:20`](../../infra/terraform/envs/dev/gke/main.tf#L20),
[`modules/vm/main.tf:20`](../../infra/terraform/modules/vm/main.tf#L20)). The next apply without
it brings both back.

```bash
./infra/session.sh up          # Terraform, Ansible, the GKE install
./infra/session.sh pause       # no nodes, VM stopped, disks and gateway IP kept
./infra/session.sh resume      # VM and nodes back, Ansible and the GKE install again
./infra/session.sh down        # everything but the registry, the state bucket and the budget
```

A change to a running session needs neither `down` nor `up`:

```bash
cd infra/ansible && ansible-playbook site.yml   # the code at HEAD to the VM; only changed containers restart
./infra/vault/to-cloud.sh                       # new policies and secrets to the VM's Vault
```

## Where things are

| What | Where |
|---|---|
| Terraform stacks | [`infra/terraform/envs/dev/`](../../infra/terraform/envs/dev/) |
| Terraform modules | [`infra/terraform/modules/`](../../infra/terraform/modules/) |
| Running one stack | [`infra/terraform/tf.sh`](../../infra/terraform/tf.sh) |
| Ansible playbook, roles, inventory | [`infra/ansible/`](../../infra/ansible/) |
| The VM's changes to the Compose stack | [`docker-compose.cloud.yml`](../../docker-compose.cloud.yml) |
| The GKE install | [`k8s/gke/up.sh`](../../k8s/gke/up.sh) |
| The local Vault's changes to the VM's | [`infra/vault/to-cloud.sh`](../../infra/vault/to-cloud.sh) |
| The VM's stores and UIs, by name, in the cluster | [`k8s/gke/vm_services.sh`](../../k8s/gke/vm_services.sh) |
| The VM's UIs behind the gateway | [`k8s/gke/vm-ingress.yaml`](../../k8s/gke/vm-ingress.yaml) |
| One command per session | [`infra/session.sh`](../../infra/session.sh) |
| Screenshots | [`images/iac/`](../../images/iac/) |
