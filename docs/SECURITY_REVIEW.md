# Stage 8 security review

**Container publication is blocked.** The local gate rejects HIGH or CRITICAL findings. The manual artifact workflow now requires the same full-stack security workflow before preparing its artifacts. The workflow also retains its API image check. Neither workflow publishes images.

## Alpine runtime candidate

The candidate replaces the Debian base for the API, its role images, and the notification bridge with digest-pinned official Python 3.12.16 on Alpine 3.24.4. The runtime keeps the hash-locked Python dependencies, UID 10001 for the API and roles, UID 65534 for the bridge, and the same SQLite directory. CI and Helm image tags and runtime entry points retain their existing contract. [Alpine support schedule](https://alpinelinux.org/releases/) · [Upstream Python build](https://github.com/docker-library/python/blob/master/3.12/alpine3.24/Dockerfile)

| Image | Hosted Debian baseline total / HIGH | Candidate total / HIGH |
| --- | ---: | ---: |
| FleetPilot API | 232 / 53 | 6 / 0 |
| Notification bridge | 232 / 53 | 6 / 0 |
| Prometheus 3.16.0 | 8 / 2 | 8 / 2 |
| Alertmanager 0.35.1 | 6 / 2 | 6 / 2 |
| Grafana 13.3.2 | 73 / 15 | 73 / 15 |

Trivy 0.76.2 scanned the Linux amd64 candidate using the vulnerability database updated November 30, 2026 at 01:09 UTC. All five images had zero CRITICAL occurrences. The Debian package occurrences listed below are absent in the candidate scans. The two images use a different distribution with its own advisory coverage. The counts describe observed scanner findings.

The unpatched Alpine image had 16 HIGH occurrences per runtime in `krb5-libs 1.22.2-r1`. The signed Alpine 3.24 feed provided `1.22.3-r0`. The candidate pins that revision and the available `libcrypto3` and `libssl3` fixes at `3.5.9-r1` and `zlib` at `1.4-r0`. All 16 HIGH matches cleared. The remaining six findings in each candidate are in the upstream pip installation at MEDIUM or LOW severity. No severity filters or gate changes were applied.

The current verified stable releases of Prometheus, Alertmanager, and Grafana match the Compose pins. Their scans still report 19 HIGH occurrences, so the combined release gate fails. The review retains the upstream images and their Go and Tempo findings below. [PR #5 hosted baseline](https://github.com/yugandhar99/GPU-FleetPilot/actions/runs/46375015596)

Local reports, the per-occurrence CSV, and the JUnit report are in `artifacts/security-remediation/`. The full suite passed 351 tests including seven live Kind tests. The Docker API probe and all three role images passed, including a recovery worker restart. An isolated Compose stack replayed inference idempotency and an advanced job across Debian → Alpine → Debian on the same SQLite volume. Prometheus targets, Grafana dashboard and data source queries, the Prometheus rule fixtures, and the Alertmanager webhook to the Alpine bridge passed. The candidate API passed Helm install, upgrade, rollback, and uninstall in `gpu-fleetpilot-lab`. A CPU Job survived controller restart and the PVC remained bound after uninstall. Candidate results cover Linux amd64 and the local lab.

## Scan results

Trivy 0.76.2 used the same vulnerability database as the Stage 7 baseline, updated November 30, 2026 at 01:09 UTC. Counts are occurrences by package and binary. Every image had zero CRITICAL occurrences in both runs.

| Artifact | Stage 7 total / HIGH | Stage 8 total / HIGH |
| --- | ---: | ---: |
| FleetPilot API | 234 / 53 | 232 / 53 |
| Notification bridge | 235 / 54 | 232 / 53 |
| Prometheus 3.16.0 | 8 / 2 | 8 / 2 |
| Alertmanager 0.35.1 | 6 / 2 | 6 / 2 |
| Grafana 13.3.1 → 13.3.2 | 89 / 20 | 73 / 15 |

The pinned Python 3.12 Trixie tag resolved to the existing digest. Debian APT confirmed signed security packages for the common application and bridge runtime layer. The bridge now includes the `libzstd1` upgrade from `1.5.7+dfsg-1` to `1.5.7+dfsg-1+deb13u1` for CVE-2026-124851. Both rebuilt images upgrade `login.defs` and `passwd` from `1:4.17.4-2` to `1:4.17.4-2+deb13u1` for CVE-2026-135901, which Trivy rated UNKNOWN. The Grafana patch upgrade reduced HIGH occurrences by five. [Debian libzstd advisory](https://security-tracker.debian.org/tracker/DSA-6657-1) · [Grafana 13.3.2 release](https://github.com/grafana/grafana/releases/tag/v13.3.2)

The two Python lock audits found zero known vulnerabilities across 38 runtime and 43 CI packages. Dockerfile, Terraform, and both Helm render scans also reported zero findings. See [Publication readiness](PUBLICATION.md) for the credential review. Raw scans and the API CycloneDX SBOM are local under `artifacts/stage8/security/`.

## Debian HIGH findings in both rebuilt images

Each published Debian image has 53 occurrences covering the same 13 CVEs. Trivy lists no fixed Trixie package for the entries below, and the APT simulation against the pinned base offered only the three packages applied above. Exposure estimates describe the local configuration and reviewed runtime surfaces. They carry no guarantee of non-exploitability.

| CVE | Installed component | Fix in scanned Trixie feeds | Local exposure assessment |
| --- | --- | --- | --- |
| CVE-2025-69720 | `libncursesw6`, `libtinfo6`, `ncurses-base`, `ncurses-bin` at `6.5+20250216-2` | None found | Terminal processing risk. The services have no interactive terminal path in their normal startup. |
| CVE-2026-107494, CVE-2026-124709 | `libssl3t64`, `openssl`, `openssl-provider-legacy` at `3.5.9-1~deb13u1` | None found | QUIC resource exhaustion. The local HTTP services do not configure QUIC. Alternate consumers may change exposure. |
| CVE-2026-119373, CVE-2026-119374 | `libsqlite3-0` at `3.46.1-7+deb13u2` | None found | FTS5 processing risk. The app owns its SQLite database and has no public FTS5 indexing or database import route. |
| CVE-2026-119379 | `libsqlite3-0` at `3.46.1-7+deb13u2` | None found | SQLite session changeset processing risk. No changeset import path was identified in the services. |
| CVE-2026-16742 | `libsystemd0`, `libudev1` at `257.13-1~deb13u1` | None found | Local home-record privilege issue in the systemd source package. The services do not run systemd-homed. |
| CVE-2026-54369 | `libacl1` at `2.3.2-2+b1` | None found | Local ACL manipulation risk. No user-facing ACL management was identified. |
| CVE-2026-76642, CVE-2026-78408, CVE-2026-78409, CVE-2026-78410 | `bsdutils` at `1:2.41.5-0+deb13u1`, `login` at `1:4.16.0-2+really2.41.5-0+deb13u1`, and `libblkid1`, `liblastlog2-2`, `libmount1`, `libsmartcols1`, `libuuid1`, `mount`, `util-linux` at `2.41.5-0+deb13u1` | None found | Local mount, namespace, and privilege-sensitive paths. The Compose runtimes are nonroot, drop all capabilities, and disallow privilege escalation. |
| CVE-2026-9538 | `perl-base` at `5.40.1-6+deb13u1` | None found | Archive processing denial of service. No archive upload or Perl processing route was identified. |

## Monitoring HIGH findings

Prometheus and Alertmanager are on their current stable upstream releases checked during this review. A fixed Go module version does not update an already-built binary. The checks used published upstream images and local deployment configuration. Reachability of linked code in each binary remains unverified. [Prometheus release](https://github.com/prometheus/prometheus/releases/tag/v3.16.0) · [Alertmanager release](https://github.com/prometheus/alertmanager/releases/tag/v0.35.1)

| CVE | Artifact and installed component | Scanner-listed component fix | Local exposure assessment |
| --- | --- | --- | --- |
| CVE-2026-78661 | Prometheus, Alertmanager, and Grafana use `golang.org/x/net` at `v0.61.0`. Grafana also includes `v0.58.0` and `v0.60.0`. | `0.62.0` | Denial of service from untrusted HTML parsing. Whether any deployed handler feeds untrusted input to the affected parser remains unverified. |
| CVE-2026-78669 | Grafana `golang.org/x/net v0.58.0` and Go stdlib `v1.26.7` | `0.60.0` for the module and `1.26.9` or `1.27.2` for Go | HTTP/2 resource exhaustion. The local Grafana endpoint is loopback and plain HTTP. Other deployment configurations may expose the affected stack. |
| CVE-2026-111943 | Grafana Go stdlib `v1.26.7` | `1.26.10` or `1.27.3` | TLS trust risk. Local Grafana uses an internal plain HTTP Prometheus data source. Additional outbound TLS destinations may change exposure. |
| CVE-2026-78667 | Grafana Go stdlib `v1.26.7` | `1.26.9` or `1.27.2` | HTTP range handling denial of service. Loopback limits access to the demo, while vulnerable handler reachability remains unverified. |
| CVE-2026-97031 | Grafana Go stdlib `v1.26.7` | `1.26.9` or `1.27.2` | TLS handshake denial of service. The local listener uses plain HTTP. |
| CVE-2026-21728 | Grafana embedded Tempo `v1.5.1-0.20260910130453-bcfe9f230c1d` | `2.8.4`, `2.9.2`, or `2.10.2` | Large-query denial of service. This Compose lab provisions Prometheus and has no Tempo service. |
| CVE-2026-28377 | Grafana embedded Tempo `v1.5.1-0.20260910130453-bcfe9f230c1d` | `2.10.3` | Sensitive configuration disclosure. This Compose lab has no Tempo or S3 configuration. |

Local controls reduce some exposure. All remaining HIGH occurrences continue to block the security gate. Recheck patched upstream images and Debian advisories before any container publication.

The hosted scan of `d12c593` confirmed the same blocking counts. The follow-up check found that the current Python slim Trixie tag still resolves to the pinned digest and that the rebuilt API image has no additional upgrades in its signed Debian feeds. The reviewed stable Prometheus, Alertmanager, and Grafana releases match the Compose pins. No additional image updates were selected, and the scanner and release gate continue to report and block all HIGH findings. [Hosted security run](https://github.com/yugandhar99/GPU-FleetPilot/actions/runs/46372147759)
