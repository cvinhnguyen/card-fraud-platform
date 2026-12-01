# Edge routing, HTTPS and secrets

**Status:** done with limits; kind cluster on the PC (namespaces `nginx-ingress`, `vault` and `external-secrets`),
reachable only from this machine; checked from Chrome and Git Bash (certificate valid until 2027-01-18).

The platform holds card data, so every UI and the public Web API sit behind one NGINX Ingress Controller. Each has its
own host name under a real domain, with HTTPS, a login and a rate limit. Every cluster secret but one lives in
HashiCorp Vault, and the External Secrets Operator (ESO) copies each into the Kubernetes Secret a pod needs, so no
password sits in the code. Without a login the protected hosts answer 401, 40 requests at once to the Web API get 12
`200` and 28 `429`, and all 16 ExternalSecrets report `SecretSynced`.

Code: [`infra/k8s/edge.sh`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/edge.sh) ·
[`infra/k8s/edge/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/infra/k8s/edge) ·
[`infra/k8s/tls.sh`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/tls.sh) ·
[`infra/k8s/vault.sh`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/vault.sh) ·
[`infra/k8s/secrets.sh`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/secrets.sh)

```mermaid
flowchart LR
    b["browser / client"] -->|"https://<host>.cvinhnguyen.duckdns.org"| n["NGINX Ingress Controller<br/>wildcard TLS, basic auth, limit_req"]
    n --> c["support: support chat"] -->|"/a2a/coordinator + support-app key"| gw["agentgateway"]
    n --> a["agents: kagent UI"]
    n --> r["registry: agentregistry UI"]
    n --> g["grafana: Grafana"]
    n --> l["logs: VictoriaLogs UI"]
    n --> t["traces: Jaeger UI"]
    n --> w["api: card support Web API (/v1, /healthz, OpenAPI page)"]
    v[("Vault<br/>secret/card-fraud/*")] -->|"External Secrets"| s["Kubernetes Secrets<br/>(htpasswd, TLS cert, keys)"]
    s -.-> n
```

## NGINX Ingress Controller

The controller is the front door of Layer 3 (LLM and agent platform), the A1 arrow of the Layer 3 picture
([architecture.md](../architecture.md#system-diagram-layer-3)). F5 NGINX Ingress Controller 5.6.3 runs in the namespace
`nginx-ingress` on the kind node's ports 80 and 443, which [`infra/k8s/kind.yaml`
L12-L14](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/kind.yaml#L12-L14) maps to
`127.0.0.1` on the PC.
[`infra/k8s/edge.sh`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/edge.sh) installs it and
the chart [`infra/k8s/edge/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/infra/k8s/edge), whose
template makes one Ingress per route in
[`infra/k8s/edge/values.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/edge/values.yaml).
The controller sits in front of the UIs (support chat, kagent, agentregistry, Grafana, VictoriaLogs, Jaeger) and the Web
API:

| Host | Service | Rubric | Login | Rate limit per client IP |
|---|---|---|---|---|
| `grafana.<domain>` | Grafana (metrics) | C37 | Grafana's own login | 20 r/s, burst 60 |
| `logs.<domain>` | VictoriaLogs UI | C38 | basic auth | 20 r/s, burst 60 |
| `traces.<domain>` | Jaeger UI | C39 | basic auth | 20 r/s, burst 60 |
| `support.<domain>` | support chat ([agents.md](../llm-platform/agents.md#support-chat-gateway-first)) | | basic auth | 5 r/s, burst 20; 300 s reads |
| `agents.<domain>` | kagent UI, the agents' admin and test console | C40, C42 | basic auth | 20 r/s, burst 60; 300 s reads |
| `registry.<domain>` | agentregistry UI | C41 | basic auth | 20 r/s, burst 60 |
| `api.<domain>` | card support Web API | C43 | basic auth | 5 r/s, burst 10 |

The template's annotations:

| Annotation | Effect |
|---|---|
| `nginx.org/basic-auth-secret` | `edge-basic-auth`, an htpasswd file for `admin` from Vault |
| `nginx.org/limit-req-rate`, `limit-req-burst` | the per-IP limit |
| `limit-req-reject-code: 429` | the answer above it |
| `redirect-to-https` | plain HTTP to HTTPS |

[`infra/k8s/edge/templates/ingresses.yaml`
L9-L29](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/edge/templates/ingresses.yaml#L9-L29):

```yaml
  annotations:
    {{- if $r.auth }}
    nginx.org/basic-auth-secret: {{ $.Values.basicAuthSecret }}
    nginx.org/basic-auth-realm: "Card fraud platform"
    {{- end }}
    nginx.org/limit-req-rate: {{ $r.rate }}
    nginx.org/limit-req-burst: {{ $r.burst | quote }}
    nginx.org/limit-req-no-delay: "true"
    nginx.org/limit-req-reject-code: "429"
    {{- if $r.streaming }}
    nginx.org/proxy-buffering: "false"
    nginx.org/proxy-read-timeout: "300s"
    {{- end }}
    {{- if $.Values.tls }}
    nginx.org/redirect-to-https: "true"
    {{- end }}
spec:
  ingressClassName: nginx
  {{- if $.Values.tls }}
  tls:
    - hosts: [{{ printf "%s.%s" $r.host $.Values.domain }}]   # no secretName: the controller's wildcard TLS secret
```

The Web API route lists its paths instead of `/`, so the MCP endpoint and `/metrics` stay inside the cluster
([`infra/k8s/edge/values.yaml`
L54-L65](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/edge/values.yaml#L54-L65)):

```yaml
  - name: web-api             # Web API that pulls data by id: card data and policy chunks (MCP server card-data)
    namespace: card-support
    host: api
    service: {name: card-data-mcp, port: 8000}
    auth: true
    rate: 5r/s
    burst: 10
    paths:                     # REST only: /mcp is reachable only through agentgateway, /metrics only by Prometheus
      - {path: /v1, type: Prefix}
      - {path: /healthz, type: Exact}
      - {path: /docs, type: Exact}           # OpenAPI page (FastAPI) and the spec it loads
      - {path: /openapi.json, type: Exact}
```

The controller and its Ingresses:

![Git Bash: the NGINX Ingress Controller pod and service, and the six Ingresses of class nginx with their hosts on ports 80 and 443](../images/edge_ingress.png)

### Each host in the browser

Each screenshot is from Chrome, logged in as `admin`.

`https://agents.cvinhnguyen.duckdns.org` (C40, C42) lists the card support agents
([agents.md](../llm-platform/agents.md#chat-with-the-agents-kagent-ui)):

![kagent UI over HTTPS at agents.cvinhnguyen.duckdns.org: the card support agents, each on model qwen3-8b](../images/edge_https_agents.png)

`https://registry.cvinhnguyen.duckdns.org` (C41):

![agentregistry UI over HTTPS at registry.cvinhnguyen.duckdns.org: the catalog with 3 agents (card-data-agent, coordinator, risk-agent)](../images/edge_https_registry.png)

`https://logs.cvinhnguyen.duckdns.org` (C38) shows 150 log lines from the last 5 minutes:

![VictoriaLogs UI over HTTPS at logs.cvinhnguyen.duckdns.org: 150 log lines of card-support and agentgateway-system in the last 5 minutes](../images/edge_https_logs.png)

`https://traces.cvinhnguyen.duckdns.org` (C39) shows 4 coordinator traces, 4.7 to 19.9 s each:

![Jaeger UI over HTTPS at traces.cvinhnguyen.duckdns.org: 4 coordinator traces through agentgateway-proxy, 4.7 to 19.9 s each](../images/edge_https_traces.png)

`https://grafana.cvinhnguyen.duckdns.org` (C37) shows 409 Web API requests and 0 failures:

![Grafana over HTTPS at grafana.cvinhnguyen.duckdns.org: the Card Support - Web API dashboard, 409 requests and 0 failures in range](../images/edge_https_grafana.png)

`https://api.cvinhnguyen.duckdns.org` (C43):

![Web API over HTTPS at api.cvinhnguyen.duckdns.org: GET /v1/cards/card_00006087 returns found true with the card's profile, daily and realtime features](../images/edge_https_api.png)

## Domain and HTTPS

The free DuckDNS domain `cvinhnguyen.duckdns.org` points at `127.0.0.1`, since the platform runs on this machine.
One Let's Encrypt wildcard certificate covers every host. The internet cannot reach the machine, so the certificate
uses the DNS-01 challenge, which proves control of the domain with a DNS record set through the DuckDNS API.
[`infra/k8s/tls.sh`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/tls.sh)
runs the client lego in a container and writes the wildcard certificate `*.cvinhnguyen.duckdns.org` into Vault, and
External Secrets syncs it to NGINX's default TLS secret, `nginx-ingress/wildcard-tls`. Certificates last 90 days, so
re-run `tls.sh` within the last 30.

[`infra/k8s/tls.sh`
L22-L28](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/tls.sh#L22-L28):

```sh
# the token reaches the container through the environment (-e NAME without a value), not the command line
DUCKDNS_TOKEN=$(val DUCKDNS_TOKEN) MSYS_NO_PATHCONV=1 docker run --rm -e DUCKDNS_TOKEN -v "$dir:/data" \
  "goacme/lego:$LEGO" run --accept-tos --dns duckdns -d "*.$DOMAIN" --key-type ec256 --path /data ${email:+--email "$email"}
sh infra/k8s/secrets.sh   # cert + key -> Vault -> nginx-ingress/wildcard-tls (needs the namespace: edge.sh first)
# ESO syncs the secret in the background: wait for it, or edge.sh would come up without TLS
for i in $(seq 60); do kubectl -n nginx-ingress get secret wildcard-tls >/dev/null 2>&1 && break; sleep 2; done
sh infra/k8s/edge.sh      # wildcard TLS on, HTTPS hosts
```

openssl verifies the certificate, and plain HTTP redirects to HTTPS:

![Git Bash: certificate *.cvinhnguyen.duckdns.org issued by Let's Encrypt YE1, valid until 2027-01-18, Verify return code 0 (ok), and HTTP 301 to https](../images/edge_tls.png)

## Login and rate limit

Without a login, Chrome shows NGINX's sign-in dialog:

![Chrome's basic-auth dialog on agents.cvinhnguyen.duckdns.org](../images/edge_basic_auth_prompt.png)

From Git Bash:

- Without a login, with a wrong password and as `admin`, the protected hosts answer 401, 401 and 200.
  Grafana answers 302, a redirect to its own login.
- On the Web API, `/v1`, `/healthz` and `/docs` answer 200, while `/mcp` and `/metrics` answer 404.
- 40 requests at once to the Web API get 12 `200` and 28 `429`.

![Git Bash: 401 / 401 / 200 on the four protected hosts and 302 on Grafana; /v1, /healthz and /docs answer 200, /mcp and /metrics are 404; 40 requests at once give 12 x 200 and 28 x 429](../images/edge_auth.png)

The same limit in the browser:

![NGINX answers 429 Too Many Requests on the Web API](../images/edge_rate_limit_429.png)

## Secrets: HashiCorp Vault + External Secrets

[`infra/k8s/vault.sh`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/vault.sh)
installs Vault 2.0.4 (namespace `vault`, dev mode) and External Secrets Operator 2.11.0 (namespace
`external-secrets`):

- Vault keeps every secret at `secret/card-fraud/<namespace>/<name>`.
- External Secrets logs in with Kubernetes auth and a read-only policy, so it holds no Vault token
  ([`infra/k8s/vault.sh`
  L30-L34](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/vault.sh#L30-L34)).
- [`infra/k8s/secrets.sh`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/secrets.sh)
  writes the values from `infra/.env` into Vault and one ExternalSecret per secret, refreshed hourly. Each
  ExternalSecret becomes one Kubernetes Secret in the namespace that needs it.
- [`infra/make_env.py`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/make_env.py)
  generates random local values for the gitignored `infra/.env`.

One call per secret writes the value to Vault and the ExternalSecret that reads it
([`infra/k8s/secrets.sh`
L40-L60](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/secrets.sh#L40-L60)):

```sh
secret() {
  ns=$1 name=$2 type=$3; shift 3
  kubectl get ns "$ns" >/dev/null 2>&1 || return 0
  json=$(for kv in "$@"; do printf '"%s":"%s",' "${kv%%=*}" "${kv#*=}"; done)
  printf '{"data":{%s}}' "${json%,}" | curl -fsS -o /dev/null -K "$hdr" --data @- \
    "http://127.0.0.1:18200/v1/secret/data/card-fraud/$ns/$name" || { echo "vault write failed: $ns/$name" >&2; return 1; }
  kubectl apply -f - >/dev/null <<EOF
apiVersion: external-secrets.io/v1
kind: ExternalSecret
metadata:
  name: $name
  namespace: $ns
  annotations: {force-sync: "$sync"}   # sync now, not at the next refresh
spec:
  refreshInterval: 1h
  secretStoreRef: {kind: ClusterSecretStore, name: vault}
  target: {name: $name, creationPolicy: Owner, template: {type: $type}}
  dataFrom: [{extract: {key: card-fraud/$ns/$name, decodingStrategy: ${DECODE:-None}}}]
EOF
  echo "  vault -> $ns/$name"
}
```

The NGINX login stores only the apr1 hash of `EDGE_ADMIN_PASSWORD`
([`infra/k8s/secrets.sh`
L78-L79](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/secrets.sh#L78-L79)):

```sh
htpasswd="admin:$(printf '%s' "$(val EDGE_ADMIN_PASSWORD)" | openssl passwd -apr1 -stdin)"
for ns in kagent agentregistry monitoring card-support; do secret "$ns" edge-basic-auth nginx.org/htpasswd htpasswd="$htpasswd"; done
```

Vault's status and the role that External Secrets uses:

![Git Bash: vault status (2.0.4, unsealed, in-memory dev mode) and the Kubernetes auth role external-secrets bound to the operator's ServiceAccount with the read-only policy card-fraud-read](../images/vault_config.png)

The secret names in Vault and their 16 ExternalSecrets, all `SecretSynced` (`vault kv list` prints no values):

![Git Bash: vault kv list of secret/card-fraud and its kagent folder, the ClusterSecretStore vault Valid, 16 ExternalSecrets SecretSynced](../images/vault_eso.png)

Jenkins keeps its own credentials outside the cluster ([cicd.md](cicd.md#credentials)). One cluster Secret skips
Vault: before each deploy, the model server pipeline writes the read-only GHCR token into the pull Secret
`serving/ghcr-pull` ([serving.md](../ml-platform/serving.md#model-release-pipeline)).

## Run it

Run these in the kind cluster after `infra/k8s/up.sh`:

```bash
sh infra/k8s/vault.sh     # Vault + External Secrets, then secrets.sh (once after up.sh; again after a cluster restart)
sh infra/k8s/edge.sh      # NGINX Ingress Controller + one Ingress per route (after observability.sh)
sh infra/k8s/tls.sh       # Let's Encrypt wildcard certificate (DNS-01), then secrets.sh and edge.sh turn HTTPS on
sh infra/k8s/secrets.sh   # after a value in infra/.env changes or a namespace is added
```

## Gotchas

- The hosts come up on plain HTTP after `tls.sh` when the TLS Secret was not synced yet, because `edge.sh` turns TLS
  on only if it exists. `tls.sh` waits up to 2 minutes for it
  ([`infra/k8s/tls.sh`
  L26-L27](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/tls.sh#L26-L27)).
  If that wait ran out, run `edge.sh` again.

## Limits

- Vault runs in dev mode, in memory and unsealed, so it is empty after a restart until `vault.sh` runs again. A real
  deployment would use Raft storage, several replicas and auto-unseal through a KMS (key management service).
- The domain points at `127.0.0.1`, so the HTTPS hosts work only on this machine.

Coursework rubric: C37 to C43, C54.
