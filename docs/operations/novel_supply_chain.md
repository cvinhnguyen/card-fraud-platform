# Novel idea: only signed images run (cosign + Kyverno admission)

**Status:** done with limits; Jenkins signs every MCP server image, Kyverno runs on kind only for the demo; last
measured on GHCR on 2026-11-21 (`card-support-mcp` #21).

The MCP (Model Context Protocol) servers' pipeline signs every image with a key only CI holds
([cosign](https://github.com/sigstore/cosign)). A [Kyverno](https://kyverno.io) admission policy refuses a Pod in
`card-support` unless its image comes from GHCR (GitHub Container Registry) with a valid signature, and pins it to the
verified digest. Image signing and admission control check what runs, while the rest of the platform checks who calls
what (gateway API keys, NetworkPolicies, Vault). In the 2026-10-24 demo Kyverno refused an unsigned image and
`alpine:3` from another registry; CI build #9 (2026-10-21) failed at signing and never deployed.

The EDAI course does not cover software supply-chain security.

Code: [`infra/k8s/supply-chain.sh`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/supply-chain.sh) ·
[`infra/k8s/supply-chain/`](https://github.com/cvinhnguyen/card-fraud-platform/tree/edbe2a6/infra/k8s/supply-chain) ·
[`services/card_support_mcp/Jenkinsfile`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/Jenkinsfile)
(stage "Sign image (cosign)")

```mermaid
flowchart LR
    j["Jenkins<br/>card-support-mcp"] -->|"1. docker build + push<br/>ghcr.io/cvinhnguyen/card-support-mcp:sha"| r[("GHCR<br/>ghcr.io/cvinhnguyen")]
    j -->|"1. cosign sign --key env://COSIGN_KEY<br/>by digest"| r
    h["helm upgrade<br/>card-data / fraud-score / policy-rag"] --> api["kube-apiserver"]
    api -->|"3. admission webhook"| k["Kyverno<br/>policy card-support-signed-images"]
    k -->|"3. verify the signature<br/>with cosign.pub (2. key in the policy)"| r
    k -->|"4. signed: admit, image@digest"| p["Pods of the MCP servers"]
    k -.->|"3. unsigned / other registry: deny"| x["rejected"]
```

## Problem

The MCP servers in `card-support` serve card data, and two hold the online stores' passwords
([`infra/k8s/secrets.sh`
L70-L74](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/secrets.sh#L70-L74)).
Before this change, the cluster ran whatever image a Deployment named.

- The registry of that time asked for no login.
- On GHCR, a leaked push token or a re-pushed tag would still run unchecked.
- A tag proves nothing: build #16 pushed commit `7da43e5` again under the same tag with a new digest.

## Keys, script and policy

| Piece | Where | Role |
|---|---|---|
| private key | `infra/.secrets/cosign.key` (gitignored), encrypted with `COSIGN_PASSWORD` | signs in CI |
| public key | [`infra/k8s/supply-chain/cosign.pub`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/supply-chain/cosign.pub) | written into the policy |
| signing script | [`infra/k8s/supply-chain.sh`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/supply-chain.sh) `sign <repo> <tag>` | signs one image by digest |
| policy | [`infra/k8s/supply-chain/signed-images.yaml`](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/supply-chain/signed-images.yaml) | admits or refuses Pods in `card-support` |

Jenkins gets the key and password as the credentials `cosign-key` and `cosign-password`, from Docker secrets
([`infra/jenkins/casc.yaml`
L28-L29](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/jenkins/casc.yaml#L28-L29)).

## Signing

The MCP servers' Jenkins pipeline ([cicd.md](cicd.md#mcp-servers)) signs each image it pushed, at Layer 3 arrow C3,
before the deploy at C4 ([architecture.md](../architecture.md#numbered-arrows-layer-3)). It runs cosign v2.6.5.
[`infra/k8s/supply-chain.sh`
L17-L33](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/supply-chain.sh#L17-L33)
looks up the tag's digest in GHCR and signs `ghcr.io/cvinhnguyen/<repo>@<digest>`. The key reaches cosign only through
its environment (`--key env://COSIGN_KEY`). Each signed image gets one signature artifact (`sha256-<digest>.sig`) in
the same registry.

The stage "Sign image (cosign)" sits between "Build + push image" and "Deploy"
([`services/card_support_mcp/Jenkinsfile`
L60-L70](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/services/card_support_mcp/Jenkinsfile#L60-L70)):

```groovy
stage('Sign image (cosign)') {
  // card-support admits only images signed with this key (Kyverno, infra/k8s/supply-chain): the signature is
  // pushed next to the image in GHCR, by digest, with the docker login above; the key only lives in cosign's
  // environment
  steps {
    withCredentials([string(credentialsId: 'cosign-key', variable: 'COSIGN_KEY'),
                     string(credentialsId: 'cosign-password', variable: 'COSIGN_PASSWORD')]) {
      sh 'sh infra/k8s/supply-chain.sh sign card-support-mcp $TAG'
    }
  }
}
```

The demo run of 2026-10-24 used the compose registry of that time (`registry:5000`), which the screenshots show. Since
2026-11-21 the same steps run against `ghcr.io/cvinhnguyen` ([Proof](#proof)). Build #13 pushed
`card-support-mcp:7da43e5`, signed that digest, and only then deployed the three servers:

![Jenkins console of card-support-mcp #13: push of 7da43e5, stage Sign image (cosign) with the key masked, signed registry:5000/card-support-mcp@sha256:933437f7..., then the helm upgrade of card-data-mcp](../images/sc_jenkins_sign.png)

The signature sits next to the image, and `cosign verify` checks it with the repo's public key:

![Git Bash: deployed tag 7da43e5, the .sig tags in the registry, cosign verify: the signatures were verified against the specified public key, for digest sha256:933437f7...](../images/sc_verify.png)

## Admission

Kyverno 1.19.1 runs only its admission controller, in the kind namespace `kyverno`. On this machine it runs only for
the demo ([Limits](#limits)). Its policy covers the Pods in
`card-support`, where the MCP servers run ([agents.md](../llm-platform/agents.md#the-three-mcp-servers)), and
enforces two rules:

| Rule | What it requires |
|---|---|
| `platform-registry-only` | the images of `card-support` Pods come from `ghcr.io/cvinhnguyen` |
| `signed-by-ci` | a signature by `cosign.pub`, with the tag replaced by the verified digest |

Replacing the tag with the digest means the Pod runs exactly the bytes Kyverno checked. The two rules in
[`infra/k8s/supply-chain/signed-images.yaml`
L14-L31](https://github.com/cvinhnguyen/card-fraud-platform/blob/edbe2a6/infra/k8s/supply-chain/signed-images.yaml#L14-L31):

```yaml
- name: platform-registry-only
  match: {any: [{resources: {kinds: [Pod, Pod/ephemeralcontainers], namespaces: [card-support]}}]}
  validate:
    failureAction: Enforce
    message: "card-support runs images from the platform registry (ghcr.io/cvinhnguyen) only"
    pattern:
      spec:
        =(containers): [{image: "ghcr.io/cvinhnguyen/*"}]
        =(initContainers): [{image: "ghcr.io/cvinhnguyen/*"}]
        =(ephemeralContainers): [{image: "ghcr.io/cvinhnguyen/*"}]
- name: signed-by-ci   # verifyImages checks containers, initContainers and ephemeralContainers
  match: {any: [{resources: {kinds: [Pod, Pod/ephemeralcontainers], namespaces: [card-support]}}]}
  verifyImages:
    - imageReferences: ["ghcr.io/cvinhnguyen/*"]
      failureAction: Enforce
      mutateDigest: true
      verifyDigest: true
      required: true
```

GHCR packages are public, so the kind node and Kyverno need no login.

In the run of 2026-10-24, after `sh infra/k8s/supply-chain.sh` installed the policy, `signed-by-ci` refused an
unsigned image and `platform-registry-only` refused `alpine:3` from another registry:

![Git Bash: Kyverno admission controller and the policy Ready; kubectl run of the unsigned image denied by signed-by-ci, of alpine:3 denied by platform-registry-only](../images/sc_denied.png)

A signed rollout was admitted, and the pods run the digest CI signed in build #13:

![Git Bash: rollout restart of fraud-score-mcp admitted; both pods run registry:5000/card-support-mcp:7da43e5@sha256:933437f7...](../images/sc_admitted.png)

## Proof

CI signs before it deploys, and the policy catches anything that bypasses the pipeline.

- Build #9 (2026-10-21) failed at signing and never deployed ([cicd.md](cicd.md#mcp-servers)).
- Unsigned and foreign images do not start, in init and ephemeral containers too ([Admission](#admission)).
- Build #16 re-pushed commit `7da43e5` with a new digest. Pods admitted before keep the digest Kyverno pinned.
- On GHCR (2026-11-21), `card-support-mcp` #21 signed `card-support-mcp:c935dd1` and Kyverno admitted it
  ([cicd.md](cicd.md#ci-test-run-of-2026-11-21)).

## Run it

Run these in the kind cluster, after `infra/k8s/up.sh`. Signing by hand needs the private key in
`infra/.secrets/cosign.key` (or `COSIGN_KEY`):

```bash
sh infra/k8s/supply-chain.sh                              # install / update: Kyverno and the policy
GHCR_USER=<user> GHCR_TOKEN=<token> sh infra/k8s/supply-chain.sh sign card-support-mcp <tag>   # CI does this in "Sign image (cosign)"
docker run --rm -v "$PWD/infra/k8s/supply-chain:/k:ro" ghcr.io/sigstore/cosign/cosign:v2.6.5 verify \
  --key /k/cosign.pub --insecure-ignore-tlog=true ghcr.io/cvinhnguyen/card-support-mcp:<tag>   # check a signature
helm uninstall kyverno -n kyverno                         # remove after the demo, then delete the *kyverno* webhook configurations
```

`<tag>` is the short commit SHA CI pushed.

## Gotchas

- The `cosign-key` credential comes out empty (`invalid pem block`): `cosign generate-key-pair` in its container
  writes the key with mode 600, which Jenkins cannot read. Write the key file as the host user.
- Kyverno refuses a `helm rollback` to a revision with an unsigned image, as `card-support-mcp` #20 hit on
  2026-11-21. Since `c935dd1`, the rollback still tries the other servers
  ([cicd.md](cicd.md#ci-test-run-of-2026-11-21)).

## Limits

- Kyverno grew kube-apiserver from about 1.2 to 2.0 GB, and the 8 GB Docker VM ran out of memory. Kyverno is
  therefore removed after the demo, while CI keeps signing. Delete its `*kyverno*` webhook configurations too: they
  fail closed, so a leftover one blocks every Pod. On a real cluster, Kyverno stays on.
- Signatures skip Rekor, the public transparency log, so `cosign verify` needs `--insecure-ignore-tlog=true`.
- The code packages are public. A bank would keep them private, as `fraud-predictor` (the model) already is.
- `kyverno.io/v1 ClusterPolicy` is deprecated in Kyverno 1.19 in favor of `ImageValidatingPolicy`. It still enforces;
  migrating means rewriting this one file.
- The agents' kagent images are outside the policy. Kyverno could verify them against the kagent project's keys.
