#!/usr/bin/env bash
# Install checksum-pinned official Linux amd64 releases into ignored workspace artifacts.
set -euo pipefail
[[ "$(uname -s):$(uname -m)" == "Linux:x86_64" ]]
directory=artifacts/delivery-tools
mkdir -p "$directory"
for tool in "$@"; do
  case "$tool" in
    kind)
      url=https://github.com/kubernetes-sigs/kind/releases/download/v0.33.0/kind-linux-amd64
      hash=aee6151561422756b764a4ae28e7f44cda5af5a9eead3cc9985112b1de8d8e0d
      ;;
    kubectl)
      url=https://dl.k8s.io/release/v1.34.11/bin/linux/amd64/kubectl
      hash=8efbb9435132a190920eb65a47a8c1ecf755ad85ab57a600c9bedbab460bb7a8
      ;;
    helm)
      url=https://get.helm.sh/helm-v3.21.4-linux-amd64.tar.gz
      hash=61f88ab166748cb19604d7884cb100ae9ccb13804ddeb98e08af167eacbb6a14
      ;;
    terraform)
      url=https://releases.hashicorp.com/terraform/1.17.2/terraform_1.17.2_linux_amd64.zip
      hash=e6f16b2f0b137ee5729caa8c4e79a3bae4ee261acd198a1fcfa8584a6296605b
      ;;
    trivy)
      url=https://github.com/aquasecurity/trivy/releases/download/v0.76.2/trivy_0.76.2_Linux-64bit.tar.gz
      hash=bc0fc726e017b8927a62b2d3531d7a84ee01769daf5c99ed866dced54089fdbf
      ;;
    *) printf 'Unknown delivery tool %s\n' "$tool" >&2; exit 2 ;;
  esac
  download="$directory/$tool.download"
  curl --proto '=https' -fsSL --retry 3 "$url" -o "$download"
  printf '%s  %s\n' "$hash" "$download" | sha256sum -c -
  case "$tool" in
    kind|kubectl) install "$download" "$directory/$tool" ;;
    helm) tar -xOzf "$download" linux-amd64/helm > "$directory/helm" ;;
    terraform) python3 -m zipfile -e "$download" "$directory" ;;
    trivy) tar -xOzf "$download" trivy > "$directory/trivy" ;;
  esac
  chmod 755 "$directory/$tool"
done
