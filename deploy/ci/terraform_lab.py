"""Verify the dedicated Kind identity before planning or applying local Terraform."""

import argparse
from pathlib import Path
import subprocess

from fleetpilot.kube.lab import ADMIN, ROOT, verify


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "apply"))
    args = parser.parse_args()
    verify()
    state = ROOT / "artifacts" / "stage7" / "terraform"
    state.mkdir(mode=0o700, parents=True, exist_ok=True)
    options = ["terraform", f"-chdir={ROOT / 'deploy/terraform/lab'}"]
    location = f"-state={state / 'lab.tfstate'}"
    plan = state / "lab.tfplan"
    if args.action == "plan":
        command = ["plan", "-input=false", location, f"-var=kubeconfig={ADMIN}", f"-out={plan}"]
    else:
        if not Path(plan).is_file():
            parser.error("run plan before apply")
        command = ["apply", "-input=false", location, str(plan)]
    subprocess.run([*options, *command], check=True)


if __name__ == "__main__":
    main()
