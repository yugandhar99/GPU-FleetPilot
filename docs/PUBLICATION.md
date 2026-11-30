# Publication readiness

The owner confirmed that FleetPilot is independent portfolio work and authorized publication of its original source under the MIT license. The proposed v1.0.0 GitHub source release is pending final approval. Container publication remains blocked. [Project license](../LICENSE) · [Third-party notices](THIRD_PARTY_NOTICES.md)

## Source and history review

- The publication branch preserves 31 feature-level commits reconstructed from the original milestone snapshots. Each reconstructed commit names its source milestone and uses its actual reconstruction timestamp. The original development branch is preserved separately. The publication tip adds licensing and documentation to the approved Stage 8 tree.
- Trivy reported zero credential findings across the 31 reconstructed snapshots and the publication tip. A historical path and diff review found no checked-in kubeconfigs, private key material, Terraform state, model weights, or personal absolute paths matching the review patterns. Commit email domains were placeholder or noreply domains.
- The tracked materials include code, tests, lab manifests, dashboards, and documentation for this project. The review found no unrelated project code, proprietary datasets, vendor binaries, or model weights. The four Grafana captures show FleetPilot's local dashboards and the Grafana interface.
- Host credentials, kubeconfigs, Terraform state, raw scans, image archives, and test databases stay outside the publication set. Keep the public narrative focused on synthetic measurements and local orchestration. [Observability capture method](OBSERVABILITY.md) · [Performance evidence](PERFORMANCE.md)

## Local delivery verification

All 348 tests passed, including seven live Kind tests. The final deployment regression rerun passed all 19 tests. Workflow syntax passed actionlint.

The four application targets and patched bridge built. The API and bridge were healthy as UIDs 10001 and 65534, respectively. All three Prometheus scrape targets were up and all four Grafana dashboards loaded. A live Grafana data source query returned the FleetPilot scrape result. Prometheus rule fixtures and Alertmanager config passed, and the local bridge received a short-lived synthetic notification from Alertmanager.

Terraform formatting and validation passed. Helm lint and both profiles rendered. The patched API image completed install, upgrade, rollback, and uninstall in `gpu-fleetpilot-lab`. The controller became ready 5.35 seconds after a rollout restart, its CPU Job finished in 21.59 seconds on its first attempt, and the result survived upgrade and rollback. Uninstall removed the release and lab RBAC binding and preserved the bound PVC. Evidence is local in `artifacts/stage8/`.

## Hosted verification

On main at `0f09bac8a9fc2cbac2fd1735e3fa227479268532`, all seven FleetPilot verification jobs passed. CodeQL completed with zero results, warnings, or errors. Source credential scanning and Python dependency audits passed. The full-stack security gate failed on 19 HIGH monitoring-image occurrences, with 2 in Prometheus, 2 in Alertmanager, and 15 in Grafana. The API and notification bridge had zero HIGH or CRITICAL findings. [Hosted verification](https://github.com/yugandhar99/GPU-FleetPilot/actions/runs/46479152852) · [CodeQL](https://github.com/yugandhar99/GPU-FleetPilot/actions/runs/46479152805) · [Security run](https://github.com/yugandhar99/GPU-FleetPilot/actions/runs/46479152880) · [Finding breakdown](RELEASE_v1.0.0.md#security-and-distribution)

## Before a future release

1. Confirm the approved source commit, recheck its hosted verification, CodeQL, and security results, and verify that the source contains the MIT license and third-party notices.
2. Obtain explicit approval for the notes, source-only scope, and final commit. GitHub `v1.0.0` identifies the source milestone. The Python package and Helm `appVersion` stay at `0.3.0`, and the Helm chart stays at `0.7.0`.
3. Confirm that `v1.0.0` is unused. After approval, create an annotated tag at the approved full commit SHA and verify its remote target.
4. Prepare a GitHub Release draft with the approved notes and zero uploaded assets. Publish after approval and verify the tag and GitHub-generated source ZIP and tar.gz. Leave the manual artifact workflow undispatched and the security gates enabled. Keep container publication blocked until the full security gate passes. [Release notes draft](RELEASE_v1.0.0.md) · [Artifact workflow](../.github/workflows/release.yml)

The source demonstrates GPU scheduling in a logical-clock simulator, local HTTP routing against a mock backend, and real Kind orchestration of synthetic CPU workloads with virtual accelerator slots. Physical NVIDIA execution, real-model performance, actual GPU costs, and production deployment are outside the validated scope. The local API assumes a trusted operator and deployment uses a single SQLite writer. External access requires authentication and deployment hardening. [Performance evidence](PERFORMANCE.md) · [Deployment assumptions](DEVSECOPS.md)
