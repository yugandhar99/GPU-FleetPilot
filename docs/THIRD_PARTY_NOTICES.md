# Third-party notices

The [MIT license](../LICENSE) applies to the original GPU FleetPilot project code. Third-party software, assets, names, and marks remain subject to their respective terms. The Git tree contains project source, configuration, dependency references, and screenshots. Package wheels, downloaded tools, upstream container images, model weights, and datasets are outside the source publication.

| Reference | Scope and terms |
| --- | --- |
| Python packages | The runtime and CI lockfiles identify pinned dependencies. Installed distributions carry their own terms. Examples include MIT for FastAPI and Pydantic, BSD-3-Clause for HTTPX and Uvicorn, Apache-2.0 for the Kubernetes Python client, and MPL-2.0 for certifi. Preserve applicable licenses and notices when redistributing distributions. |
| Prometheus and Alertmanager | Compose references upstream images. Their application sources use Apache-2.0. Container layers can include additional components with separate terms. [Prometheus license](https://github.com/prometheus/prometheus/blob/v3.16.0/LICENSE) · [Alertmanager license](https://github.com/prometheus/alertmanager/blob/v0.35.1/LICENSE) |
| Grafana and dashboard screenshots | Compose references the Grafana OSS image. Grafana uses AGPLv3. The four included screenshots document FleetPilot's own dashboards rendered in Grafana. Grafana's interface and marks shown in the captures retain their applicable rights. [OSS image documentation](https://grafana.com/docs/grafana/latest/setup-grafana/installation/docker/) · [Grafana licensing](https://grafana.com/licensing/) |
| Python, Alpine, legacy Debian runtime, Kind node images, and BusyBox | The project references upstream images. Review component-level terms for any later redistribution, including source obligations for covered components. [BusyBox license](https://busybox.net/license.html) |
| Downloaded infrastructure tools | Kind, kubectl, Helm, Terraform, and Trivy are obtained from upstream. The pinned Terraform CLI has its own Business Source License terms. [Terraform 1.17.2 license](https://github.com/hashicorp/terraform/blob/v1.17.2/LICENSE) |

Any future binary or image distribution requires a review of the exact artifacts, including applicable notices, attribution, and source obligations. Container publication remains disabled. [Security review](SECURITY_REVIEW.md)
