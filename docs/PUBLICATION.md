# Publication readiness

The local portfolio source, benchmark evidence, and draft release notes are ready for owner review. GitHub setup, public repository creation, release tagging, and publishing are pending approval. Workflows use pinned action revisions and define automated tests, configuration validation, security scanning, and manual workflow artifact preparation. No registry push or public release is configured.

## Source and history review

- Scanned the eight commits reachable from the local branch before Stage 8. Trivy reported zero secret findings in all eight tracked snapshots. A separate historical path and diff review found no checked-in kubeconfigs, private key material, Terraform state, model weights, or personal absolute paths matching the review patterns. Commit email domains were placeholder or noreply domains.
- Trivy also reported zero credential findings in the Stage 8 publication candidate. Local documentation links and anchors passed validation.
- The tracked code, tests, lab manifests, dashboard definitions, and docs form a self-contained project with an incremental history. The review found no unrelated project code, proprietary datasets, vendor binaries, or model weights. Grafana captures are outputs of this project's local dashboards. This supports describing FleetPilot as independent portfolio work based on the repository evidence. Authorship and redistribution rights still require owner confirmation.
- Host credentials, kubeconfigs, Terraform state, raw scans, image archives, and test databases stay outside the publication set. Keep the public narrative focused on synthetic measurements and local orchestration. [Observability capture method](OBSERVABILITY.md) · [Performance evidence](PERFORMANCE.md)

## Local delivery verification

All 348 tests passed, including seven live Kind tests. The final deployment regression rerun passed all 19 tests. Workflow syntax passed actionlint.

The four application targets and patched bridge built. The API and bridge were healthy as UIDs 10001 and 65534, respectively. All three Prometheus scrape targets were up and all four Grafana dashboards loaded. A live Grafana data source query returned the FleetPilot scrape result. Prometheus rule fixtures and Alertmanager config passed, and the local bridge received a short-lived synthetic notification from Alertmanager.

Terraform formatting and validation passed. Helm lint and both profiles rendered. The patched API image completed install, upgrade, rollback, and uninstall in `gpu-fleetpilot-lab`. The controller became ready 5.35 seconds after a rollout restart, its CPU Job finished in 21.59 seconds on its first attempt, and the result survived upgrade and rollback. Uninstall removed the release and lab RBAC binding and preserved the bound PVC. Evidence is local in `artifacts/stage8/`.

## Before a future release

1. Review the intended source and history for publication and select an explicit project license. No license has been assigned in this repository.
2. Confirm the destination and visibility before adding or pushing to any Git remote. Run hosted CI and CodeQL there and review the results. Hosted workflows and production deployment are unverified.
3. Review the proposed notes and obtain explicit approval before creating a `v1.0.0` tag or release.
4. Keep container publication disabled while the full security gate reports HIGH findings. Rebuild and rescan against current upstream images before considering promotion. [Security review](SECURITY_REVIEW.md)

The current scope supports a local portfolio demonstration. External access would require authentication and deployment hardening. The current local API assumes a trusted operator, and deployment uses a single SQLite writer. [Deployment assumptions](DEVSECOPS.md)
