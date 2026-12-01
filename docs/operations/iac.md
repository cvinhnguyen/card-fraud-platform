# Infrastructure as code (Azure)

**Status:** done with limits; Azure resource group `rg-cardfraud-dev` in `polandcentral`, only for the length of one
IaC run; quotas and screenshots from the 2026-10-22 run below, `terraform apply` rechecked on 2026-11-13.

One infrastructure-as-code (IaC) run creates a small Azure environment, deploys the fraud model server
([serving.md](../ml-platform/serving.md)) to a VM and to AKS (Azure Kubernetes Service), checks that it answers and then
destroys everything. Terraform creates the resources, Ansible configures the VM and kubectl deploys to AKS, all from the
PC, where the rest of the platform stays. In the runs below, `terraform apply` created 13 resources, the VM's model
server answered with version 1 of the registry, AKS ran it with 2/2 pods ready, and `terraform destroy` removed all 13.
An Azure for Students subscription ($100 credit) limits it to `polandcentral`, with 2 vCPU each for the VM and the AKS
node ([Why not all of it on Azure](#why-not-all-of-it-on-azure)).

Code: [`infra/terraform/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/infra/terraform) ·
[`infra/ansible/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/infra/ansible) ·
[`infra/k8s/aks/predictor.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/aks/predictor.yaml)

```mermaid
flowchart LR
    tf["Terraform<br/>infra/terraform/envs/dev"] -->|azurerm 5| rg["resource group rg-cardfraud-dev<br/>polandcentral"]
    rg --> net["module network<br/>VNet, subnet, NSG"]
    rg --> vm["module vm<br/>Ubuntu 24.04, B2s_v2"]
    rg --> aks["module aks<br/>AKS Free tier, 1 node B2s_v2"]
    rg --> acr["module acr<br/>container registry, Basic"]
    acr -->|AcrPull: kubelet identity| aks
    tf -->|writes| inv["ansible/inventory/hosts.ini<br/>.secrets/aks-kubeconfig"]
    inv --> ans["Ansible<br/>infra/ansible/site.yml"]
    ans -->|SSH: model server, node_exporter| vm
    inv -->|kubectl apply<br/>infra/k8s/aks/predictor.yaml| aks
```

## Terraform

[`infra/terraform/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/infra/terraform)
has one module per service and one folder per environment (VNet: virtual network; NSG: network security group):

```text
infra/terraform/
  modules/network/   VNet, subnet, NSG: only the admin's IP reaches SSH (22), the model server (8080), node_exporter (9100)
  modules/vm/        static public IP, NIC, Ubuntu 24.04 VM, SSH key login only
  modules/aks/       AKS Free tier (no control plane fee), 1 system node, Azure CNI overlay, managed identity
  modules/acr/       container registry (Basic, no admin user): AKS pulls with its kubelet identity
  envs/dev/          the resource group + the 4 modules + AcrPull for AKS; writes Ansible's inventory and the AKS kubeconfig
```

A run also writes the gitignored `infra/ansible/inventory/hosts.ini`, `infra/.secrets/aks-kubeconfig` and
Terraform state.

- azurerm 5 registers no resource providers on its own, so `resource_providers_to_register` lists the four needed
  ([`infra/terraform/envs/dev/versions.tf`
  L16-L22](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/terraform/envs/dev/versions.tf#L16-L22)).
- `admin_cidr` must be one address (`/32`). The AKS API server takes it as its only authorized IP range
  ([`infra/terraform/modules/aks/main.tf`
  L27-L29](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/terraform/modules/aks/main.tf#L27-L29)).

The environment itself is
[`infra/terraform/envs/dev/main.tf`
L17-L62](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/terraform/envs/dev/main.tf#L17-L62).
The `admin_cidr` variable accepts only one address ([`infra/terraform/envs/dev/variables.tf`
L13-L21](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/terraform/envs/dev/variables.tf#L13-L21)):

```hcl
variable "admin_cidr" {
  description = "The admin's public IP as /32: the only source allowed to reach the VM and the AKS API server"
  type        = string

  validation {
    condition     = can(cidrhost(var.admin_cidr, 0)) && endswith(var.admin_cidr, "/32")
    error_message = "admin_cidr must be one address as /32 (the admin's public IP)."
  }
}
```

The NSG lets only that address reach the service ports ([`infra/terraform/modules/network/main.tf`
L36-L46](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/terraform/modules/network/main.tf#L36-L46)):

```hcl
  security_rule {
    name                       = "services-from-admin"
    priority                   = 110
    direction                  = "Inbound"
    access                     = "Allow"
    protocol                   = "Tcp"
    source_port_range          = "*"
    destination_port_ranges    = [for p in var.service_ports : tostring(p)]
    source_address_prefix      = var.admin_cidr
    destination_address_prefix = "*"
  }
```

### Run on 2026-10-22

`terraform apply` from an empty state created 13 resources, the AKS cluster in 3m23s:

![terraform apply in Git Bash: 13 resources created, the AKS cluster in 3m23s](../images/iac_terraform_apply.png)

The resource group in the Azure Portal holds 8 resources:

![Resource group rg-cardfraud-dev with its 8 Azure resources: AKS, container registry, NIC, NSG, public IP, VM, disk, VNet](../images/iac_portal_rg.png)

![Resource visualizer of rg-cardfraud-dev: the VM with its disk and NIC, the NIC with its public IP and VNet, the NSG; the registry and the AKS cluster](../images/iac_portal_visualizer.png)

![VM vm-cardfraud-dev-serving: Running, Standard B2s v2, Ubuntu 24.04, Poland Central](../images/iac_portal_vm.png)

![AKS aks-cardfraud-dev: Kubernetes 1.36.4, Free tier, Azure CNI Overlay, 1 node pool, container registry crcardfrauddev](../images/iac_portal_aks.png)

During the run, the region's vCPU and public IP quotas were full:

![terraform state list and az usage in Git Bash: Total Regional vCPUs 6 of 6, GPU families 0 of 0, Public IP Addresses 3 of 3](../images/iac_quota.png)

### Run on 2026-11-13

`terraform apply` with the authorized IP range created 13 resources. `kubectl get nodes` from the admin address
answered with 1 node Ready.

## Ansible

[`infra/ansible/site.yml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/ansible/site.yml)
applies four roles to the Terraform VM over SSH:

| Role | What it does |
|---|---|
| `common` | base packages, `ufw`: deny inbound except 22 / 8080 / 9100 (see [Gotchas](#gotchas)) |
| `docker` | Docker engine and compose plugin, started at boot |
| `predictor` | copies `services/predictor` (code + production model), builds the image on the VM, runs it with compose and checks it |
| `node_exporter` | host metrics for Prometheus on :9100 |

A code or model change rebuilds the image. The play fails unless the model answers a smoke prediction
([`infra/ansible/roles/predictor/tasks/main.yml`
L25-L44](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/ansible/roles/predictor/tasks/main.yml#L25-L44)):

```yaml
- name: Model is loaded and ready
  ansible.builtin.uri:
    url: "http://localhost:{{ predictor_port }}/v1/models/{{ predictor_model_name }}"
  register: ready
  until: ready.status == 200 and ready.json.ready | default(false)
  retries: 30
  delay: 5

- name: Smoke prediction (an empty instance, every feature missing)
  ansible.builtin.uri:
    url: "http://localhost:{{ predictor_port }}/v1/models/{{ predictor_model_name }}:predict"
    method: POST
    body_format: json
    body: {instances: [{}]}
  register: prediction
  failed_when: prediction.json.predictions | length != 1

- name: Served model version
  ansible.builtin.debug:
    msg: "model {{ prediction.json.model_version }}, score {{ prediction.json.predictions[0] }}"
```

The first run on the new VM made 9 changes, and the model answered with version 1 of the registry:

![first ansible-playbook run in Git Bash: the predictor role builds and checks the model server, ok=17 changed=9](../images/iac_ansible_run1.png)

<details>
<summary>Full log of a first run (2026-10-21, the same tasks)</summary>

```text
$ ansible-playbook site.yml

PLAY [Model-serving VM] ********************************************************

TASK [Gathering Facts] *********************************************************
ok: [vm-cardfraud-dev-serving]

TASK [common : Base packages] **************************************************
ok: [vm-cardfraud-dev-serving]

TASK [common : Allow SSH before the firewall goes up] **************************
changed: [vm-cardfraud-dev-serving]

TASK [common : Allow the service ports] ****************************************
changed: [vm-cardfraud-dev-serving] => (item=8080)
changed: [vm-cardfraud-dev-serving] => (item=9100)

TASK [common : Firewall on, deny other inbound] ********************************
changed: [vm-cardfraud-dev-serving]

TASK [docker : Docker engine and compose plugin] *******************************
changed: [vm-cardfraud-dev-serving]

TASK [docker : Docker running and started at boot] *****************************
ok: [vm-cardfraud-dev-serving]

TASK [predictor : Model server source and model] *******************************
changed: [vm-cardfraud-dev-serving]

TASK [predictor : Compose file] ************************************************
changed: [vm-cardfraud-dev-serving]

TASK [predictor : Model server running] ****************************************
[WARNING]: Docker compose: unknown predictor: pull access denied for fraud/predictor, repository does not exist or may require 'docker login'
[WARNING]: Docker compose: unknown None: Docker Compose is configured to build using Bake, but buildx isn't installed
changed: [vm-cardfraud-dev-serving]

TASK [predictor : Flush the rebuild before the checks] *************************

RUNNING HANDLER [predictor : Rebuild model server] *****************************
changed: [vm-cardfraud-dev-serving]

TASK [predictor : Model is loaded and ready] ***********************************
ok: [vm-cardfraud-dev-serving]

TASK [predictor : Smoke prediction (an empty instance, every feature missing)] ***
ok: [vm-cardfraud-dev-serving]

TASK [predictor : Served model version] ****************************************
ok: [vm-cardfraud-dev-serving] => {
    "msg": "model 1, score 0.01143606100231409"
}

TASK [node_exporter : node_exporter] *******************************************
changed: [vm-cardfraud-dev-serving]

TASK [node_exporter : node_exporter running and started at boot] ***************
ok: [vm-cardfraud-dev-serving]

TASK [node_exporter : Metrics answer] ******************************************
ok: [vm-cardfraud-dev-serving]

PLAY RECAP *********************************************************************
vm-cardfraud-dev-serving   : ok=17   changed=9    unreachable=0    failed=0    skipped=0    rescued=0    ignored=0
```

</details>

The `pull access denied` warning is expected, because the image is built on the VM. A second run makes 0 changes:

![second ansible-playbook run in Git Bash: ok=16 changed=0](../images/iac_ansible_run2.png)

From the PC, curl reaches the model server and node_exporter through the NSG:

![curl to the model server (8080) and node_exporter (9100) on the VM](../images/iac_vm_http.png)

## AKS: the same model server, from ACR

AKS runs the same model server image as the local platform. The predictor pipeline's image in GHCR (GitHub
Container Registry) is pushed as `fraud/predictor:1` to ACR (Azure Container Registry), the registry Terraform
creates. Terraform grants the kubelet identity `AcrPull` on the registry, so the cluster pulls without a pull secret
([`infra/terraform/envs/dev/main.tf`
L65-L70](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/terraform/envs/dev/main.tf#L65-L70)):

```hcl
resource "azurerm_role_assignment" "aks_acr_pull" {
  scope                            = module.acr.id
  role_definition_name             = "AcrPull"
  principal_id                     = module.aks.kubelet_object_id
  skip_service_principal_aad_check = true
}
```

[`infra/k8s/aks/predictor.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/aks/predictor.yaml)
is a plain Deployment with 2 replicas, since one B2s v2 node has no room for KServe. A `LoadBalancer` Service gets
no public IP here (`PublicIPCountLimitReached`), so the Service is a `ClusterIP`, checked through
`kubectl port-forward`:

![kubectl on AKS: the node, card-fraud 2/2 from crcardfrauddev.azurecr.io/fraud/predictor:1, tag 1 in ACR, a prediction through port-forward](../images/iac_aks_predictor.png)

![AKS Workloads: card-fraud in namespace serving, 2/2 ready, next to the kube-system deployments](../images/iac_portal_aks_workloads.png)

![ACR crcardfrauddev, Repositories: fraud/predictor](../images/iac_portal_acr.png)

## Destroy

Azure bills the VM and the node by the hour, so every run ends with `terraform destroy` ([Run it](#run-it)).
`terraform destroy` removed all 13 resources, including the resource group:

![terraform destroy in Git Bash: 13 destroyed, the resource group no longer exists](../images/iac_terraform_destroy.png)

## Why not all of it on Azure

Only the model server goes to Azure, and only for one IaC run:

| Where | What | Lifetime |
|---|---|---|
| The Windows PC (Ryzen 5 3600, 16 GB RAM, GTX 1070) | Layers 1-3: compose, the kind cluster, the llama.cpp model servers on the GPU | always |
| Azure, `rg-cardfraud-dev` in `polandcentral` | the VM and AKS, each running the fraud model server | one IaC run |
| SaaS | GitHub and GHCR, Langfuse Cloud EU, Groq (side B of the LLM A/B test), Let's Encrypt + DuckDNS | always |

In [architecture.md](../architecture.md#deployment) this split is the Azure box of the overview and the right side
of the deployment picture.

Every part is a container image, compose service or Helm chart, so most of it could move:

| On the PC | On Azure it would be |
|---|---|
| kind cluster: KFP, KServe, kagent, agentgateway, monitoring, Vault | AKS with the same charts and manifests; the NodePorts become a load balancer or the NGINX ingress |
| compose services: Kafka, Spark, Airflow, DataHub, Postgres, Redis, SeaweedFS | VMs configured by Ansible, or managed services: Event Hubs (Kafka API), Blob Storage, Azure Database for PostgreSQL, Azure Cache for Redis |
| llama.cpp on the GTX 1070 | a GPU VM, or an LLM API such as Groq (already side B of the A/B test) |

The subscription keeps it on the PC. Quotas are from the run on 2026-10-22 ([quota screenshot](#run-on-2026-10-22)),
and prices are Linux pay-as-you-go in `polandcentral`.

- Only `polandcentral` lets AKS use the B-series sizes that the quota covers.
- The vCPU quota is 6 per region: the run takes 4, and another VM in the subscription takes the last 2.
- The 3 public IPs per region are all taken, so the model server on AKS gets no load balancer
  ([AKS](#aks-the-same-model-server-from-acr)).
- GPU sizes have a quota of 0, so the chat and embedding models cannot run there.
- A 16 GB VM for the compose services costs about $168 a month, so the $100 credit would last about 18 days.

A run of an hour or two costs under a dollar of credit.

## Run it

Create the resources with Terraform:

```bash
az login && export ARM_SUBSCRIPTION_ID=$(az account show --query id -o tsv)
cd infra/terraform/envs/dev
terraform init
terraform apply -var admin_cidr=$(curl -s https://api.ipify.org)/32
kubectl --kubeconfig ../../../.secrets/aks-kubeconfig get nodes
```

Fill `services/predictor/model/` from MLflow with `python services/predictor/fetch_model.py --alias production`, then
run the playbook from the repo root:

```bash
# macOS / Linux
pip install ansible==14.5.0 && cd infra/ansible && ansible-playbook site.yml
# Windows: Ansible has no Windows control node, so it runs in a container (infra/ansible/Dockerfile)
docker build -t fraud/ansible:14.5.0 infra/ansible
docker run --rm -v "$PWD:/work:ro" -v "$HOME/.ssh/id_ed25519:/key:ro" fraud/ansible:14.5.0 ansible-playbook site.yml
```

Push the model image to ACR and deploy it on AKS:

```bash
az acr login -n crcardfrauddev
docker login ghcr.io -u <user>    # fraud-predictor is a private package; the token is read from the prompt
docker pull ghcr.io/cvinhnguyen/fraud-predictor:v1-<commit>   # the image the predictor pipeline pushed
docker tag ghcr.io/cvinhnguyen/fraud-predictor:v1-<commit> crcardfrauddev.azurecr.io/fraud/predictor:1
docker push crcardfrauddev.azurecr.io/fraud/predictor:1
sed -e "s#ACR#crcardfrauddev.azurecr.io#; s#MODEL_VERSION#1#" infra/k8s/aks/predictor.yaml |
  kubectl --kubeconfig infra/.secrets/aks-kubeconfig apply -f -
```

Destroy everything when done:

```bash
cd infra/terraform/envs/dev
terraform destroy -var admin_cidr=0.0.0.0/32     # the VM and the node are billed by the hour
```

## Gotchas

- Port 8080 on the VM stays open despite `ufw`, because Docker writes its own iptables rules first. The NSG is the
  firewall that holds.
- `ssh` in the Ansible container refuses the key, because files mounted from Windows are world-readable. The
  container copies the key with mode 600 first
  ([`infra/ansible/Dockerfile`
  L8](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/ansible/Dockerfile#L8)).
- `[Errno 12] Cannot allocate memory` while reading `model.json`: the Docker Desktop VM was loaded. Rerun the play.
- AKS rejects `Standard_B2s_v2` in `germanywestcentral`, so the run uses `polandcentral`.
- `404` errors right after the VNet is created are transient.

## Limits

- The Terraform state is local, since one person runs this. A team would keep it in an azurerm backend.
- Only the model server runs in the cloud, and on AKS it runs without KServe and without a public IP
  ([AKS](#aks-the-same-model-server-from-acr)).
