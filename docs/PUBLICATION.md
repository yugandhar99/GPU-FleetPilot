# Publication readiness

The owner confirmed that FleetPilot is independent portfolio work and authorized publication of its original source under the MIT license. GitHub setup and the public source push are separate steps. Release tagging and container publication remain out of scope. [Project license](../LICENSE) · [Third-party notices](THIRD_PARTY_NOTICES.md)

## Source and history review

- The publication branch preserves 31 feature-level commits reconstructed from the original milestone snapshots. Each reconstructed commit names its source milestone and uses its actual reconstruction timestamp. The original development branch is preserved separately. The publication tip adds licensing and documentation to the approved Stage 8 tree.
- Trivy reported zero credential findings across the 31 reconstructed snapshots and the publication tip. A historical path and diff review found no checked-in kubeconfigs, private key material, Terraform state, model weights, or personal absolute paths matching the review patterns. Commit email domains were placeholder or noreply domains.
- The tracked materials include code, tests, lab manifests, dashboards, and documentation for this project. The review found no unrelated project code, proprietary datasets, vendor binaries, or model weights. The four Grafana captures show FleetPilot's local dashboards and the Grafana interface.
- Host credentials, kubeconfigs, Terraform state, raw scans, image archives, and test databases stay outside the publication set. Keep the public narrative focused on synthetic measurements and local orchestration. [Observability capture method](OBSERVABILITY.md) · [Performance evidence](PERFORMANCE.md)

## Local delivery verification

All 348 tests passed, including seven live Kind tests. The final deployment regression rerun passed all 19 tests. Workflow syntax passed actionlint.

The four application targets and patched bridge built. The API and bridge were healthy as UIDs 10001 and 65534, respectively. All three Prometheus scrape targets were up and all four Grafana dashboards loaded. A live Grafana data source query returned the FleetPilot scrape result. Prometheus rule fixtures and Alertmanager config passed, and the local bridge received a short-lived synthetic notification from Alertmanager.

Terraform formatting and validation passed. Helm lint and both profiles rendered. The patched API image completed install, upgrade, rollback, and uninstall in `gpu-fleetpilot-lab`. The controller became ready 5.35 seconds after a rollout restart, its CPU Job finished in 21.59 seconds on its first attempt, and the result survived upgrade and rollback. Uninstall removed the release and lab RBAC binding and preserved the bound PVC. Evidence is local in `artifacts/stage8/`.

## Before a future release

1. Use the approved public source tree and keep third-party notices with it.
2. Verify the destination and advance GitHub `main` one commit at a time. Review hosted CI and CodeQL results after publishing. Hosted workflows and production deployment are unverified.
3. Review the proposed notes and obtain explicit approval before creating a `v1.0.0` tag or release.
4. Keep container publication disabled while the full security gate reports HIGH findings. Rebuild and rescan against current upstream images before considering promotion. [Security review](SECURITY_REVIEW.md)

The current scope supports a local portfolio demonstration. External access would require authentication and deployment hardening. The current local API assumes a trusted operator, and deployment uses a single SQLite writer. [Deployment assumptions](DEVSECOPS.md)
