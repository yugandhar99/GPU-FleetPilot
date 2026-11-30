# Stage 7 DevSecOps and delivery

See the [Stage 8 security review](SECURITY_REVIEW.md) and [local delivery verification](PUBLICATION.md#local-delivery-verification) for the updated image scans and release status.

The Docker runtime smoke uses `bash deploy/ci/verify_docker_api.sh <image>`. Docker can publish the host port before Uvicorn starts accepting HTTP connections. In that window, the original hosted smoke received curl exit 56, and the same sequence reproduced locally before the app returned HTTP 200. The smoke now probes at most 20 times with a two-second request timeout, checks for early container exit, and collects container state and logs on failure. A successful check still requires HTTP 200 from `/ready` and UID 10001.

FleetPilot ships four Docker targets. The combined `api` is the Compose and Helm entry point. The `scheduler`, `inference-worker`, and `recovery-controller` targets run role-specific endpoints and use their own data volumes. Each image runs as UID 10001 with hash-locked Python dependencies. The runtime holds an exclusive SQLite volume lock. Helm uses one replica and a Recreate deployment strategy.

## Local operation

Run the commands from the repository root with Python 3.12 and the CI lock installed. Put the checksum-verified tools from `deploy/ci/install-tools.sh` on `PATH`.

```sh
docker compose up -d --build --wait
PYTHONPATH=. python deploy/ci/verify_compose.py
```

The Compose project is `gpu-fleetpilot-delivery`. Connect to the API at `127.0.0.1:19481`, Prometheus at `127.0.0.1:19490`, and Grafana at `127.0.0.1:19400`. The endpoints are bound to loopback and Grafana allows anonymous viewers. Use this stack for local synthetic workloads. The application and dashboards use illustrative GPU and cost figures.

For Kubernetes, use the configured `gpu-fleetpilot-lab` from [the dedicated lab guide](KUBERNETES_GPU.md). The Helm verifier checks the cluster identity and namespace UIDs before installing into `fleetpilot-stage7`. It leaves the SQLite PVC for replay or inspection. The production values require an image digest when pulling from a registry. Supply the approved digest and an operator-managed single-writer claim for that profile.

```sh
docker build --target api --provenance=false -t gpu-fleetpilot:stage7-local .
mkdir -p artifacts/stage7
docker image save --platform linux/amd64 -o artifacts/stage7/fleetpilot.tar gpu-fleetpilot:stage7-local
KUBECONFIG="$PWD/artifacts/kind-lab/admin.kubeconfig" \
  kind load image-archive artifacts/stage7/fleetpilot.tar --name gpu-fleetpilot-lab
PYTHONPATH=. python deploy/ci/verify_lab.py
```

Terraform uses the same verified cluster with its own `fleetpilot-stage7-tf` namespace. Its local plan and state live under `artifacts/stage7/terraform/`. Keep those files private.

CI pins Terraform 1.17.2, the version used by the Dependabot Terraform update job. The lab still accepts Terraform 1.13 and constrains future upgrades below 1.18. The Kubernetes provider remains pinned and CI initializes it with the checked-in lockfile in read-only mode.

```sh
terraform fmt -check -recursive deploy/terraform
terraform -chdir=deploy/terraform/lab init -backend=false -input=false -lockfile=readonly
terraform -chdir=deploy/terraform/lab validate
PYTHONPATH=. python deploy/ci/terraform_lab.py plan
PYTHONPATH=. python deploy/ci/terraform_lab.py apply
```

## Local validation, November 30, 2026

- **Regression suite:** 348 passed, including seven live Kind tests, with no skips or failures. Stage 7 preserves the earlier test files and adds `tests/test_deployment.py`. The original `artifacts/stage7/full.xml` was present on disk and ignored by Git, so it was absent from the WIP commit. The Python 3.12 rerun wrote `artifacts/stage7/full-resumed.xml`. The initial resume attempt used host Python 3.14 with cached Python 3.12 wheels and failed during collection. CI now uploads JUnit XML for each Python matrix job.
- **Terraform:** Formatting and configuration validation passed. The saved initial apply created six resources. The fresh plan found no drift and apply reported zero additions, changes, or deletions. The service account could read its named ConfigMap and was denied secret listing, other ConfigMaps, and access to the same name in the default namespace. Terraform 1.13.5 warns about the helper's local `-state` argument.
- **Docker:** All four image targets built. The API and each role image passed readiness as UID 10001. After the disposable recovery worker was killed and restarted with the same volume, the synthetic job completed on attempt two in 7.64 seconds of measured recovery time. The verifier resolves the Docker-assigned port after restart.
- **Docker Compose:** The application reached Docker's healthy status. Prometheus reported FleetPilot, Prometheus, and Alertmanager up. All four Grafana dashboards loaded, and a Grafana data source query returned the live FleetPilot scrape result. A Compose restart preserved inference idempotency and the completed advanced workload. Prometheus config, its 12 alert rules and rule fixtures, and Alertmanager configuration passed their tool checks.
- **Helm:** Lint, the test and production template renders, and local chart packaging passed. Install, upgrade, rollback, and uninstall succeeded only on `gpu-fleetpilot-lab`. A virtual CPU Job survived a controller restart and completed in 23.04 seconds on its first attempt. Upgrade and rollback preserved the result and toggled recovery as expected. The app's lab identity was denied secret listing. Uninstall removed the release and its lab RoleBinding and left the PVC bound.
- **Debian package availability:** The earlier failed availability probe had no saved output establishing its cause. A strict APT index refresh succeeded against Debian Trixie, updates, and security. The security repository offered `libzstd1=1.5.7+dfsg-1+deb13u1`, and all four application targets built with that exact revision. The updated image scan dropped the associated HIGH finding.

## Security and delivery status

Trivy 0.76.2 used the vulnerability database dated 2026-11-30 01:09 UTC. Counts are scanner occurrences. A finding can recur across packages or binaries. The results describe scanner matches. Runtime reachability was outside this validation.

| Image | Total | High | Critical |
| --- | ---: | ---: | ---: |
| FleetPilot API, Debian 13.8 | 234 | 53 | 0 |
| Python 3.12 slim Trixie notification bridge | 235 | 54 | 0 |
| Prometheus 3.16.0 | 8 | 2 | 0 |
| Alertmanager 0.35.1 | 6 | 2 | 0 |
| Grafana 13.3.1 | 89 | 20 | 0 |

Trivy lists no fixed Debian package version for the API image's remaining 53 HIGH occurrences, covering 13 advisory IDs. The bridge still inherits the upstream base's `libzstd1` finding. The Prometheus and Alertmanager HIGH findings are for `golang.org/x/net` and repeat in each image's two Go binaries. Grafana's HIGH findings cover Go runtime, `golang.org/x/net`, and Tempo advisories. Trivy lists fixed component versions for those Go findings. The scanned upstream binaries still contain the affected versions.

The locked Python audits reported zero known vulnerabilities across 38 runtime and 43 CI packages, with no skipped packages. Trivy reported zero findings in the source credential scan, Dockerfile, Terraform, and both Helm renders. The CycloneDX SBOM and per-image reports are under `artifacts/stage7/resumed-security/`. The repository security gate still fails on the HIGH findings. The release workflow therefore remains blocked at its image gate with the current scan data.

Workflow syntax passed actionlint. Hosted GitHub Actions, CodeQL analysis, registry delivery, and production Kubernetes deployment remain unverified. Local validation uses synthetic CPU workloads in Kind. No images were published.
