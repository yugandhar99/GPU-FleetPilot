"""Exercise the Docker smoke script without requiring a Docker daemon."""

import os 
from pathlib import Path
import subprocess

import pytest


SCRIPT = Path(__file__).resolve().parents[1] / "deploy/ci/verify_docker_api.sh"


@pytest.mark.parametrize(
    ("scenario", "attempts", "message"),
    [
        ("reset", 2, "FleetPilot ready as UID 10001 (attempt 2)."),
        ("exited", 1, "FleetPilot stopped before readiness (state: exited)."),
        ("unready", 20, "FleetPilot did not become ready after 20 attempts (last HTTP code: 503)."),
    ],
)
def test_docker_smoke_retries_only_until_ready_or_failed(tmp_path, scenario, attempts, message):
    commands = {
        "docker": """#!/usr/bin/env bash
printf '%s\n' "$*" >> "$CALLS"
case "$1" in
  run) echo smoke-container ;;
  port) echo 127.0.0.1:19481 ;;
  inspect)
    if [[ "$3" == '{{json .State}}' ]]; then
      echo '{"ExitCode":1}'
    elif [[ "$SCENARIO" == exited && -e "$PROBED" ]]; then
      echo exited
    else
      echo running
    fi ;;
  logs) echo 'fixture container diagnostics' ;;
  exec) echo 10001 ;;
  rm) ;;
  *) exit 2 ;;
esac
""",
        "curl": """#!/usr/bin/env bash
echo curl >> "$CALLS"
if [[ "$SCENARIO" == unready ]]; then
  printf 503
  exit 22
fi
if [[ ! -e "$PROBED" ]]; then
  touch "$PROBED"
  printf 000
  echo 'curl: (56) Recv failure: Connection reset by peer' >&2
  exit 56
fi
printf 200
""",
        "sleep": "#!/usr/bin/env bash\nexit 0\n",
    }
    for name, content in commands.items():
        path = tmp_path / name
        path.write_text(content)
        path.chmod(0o755)
    calls = tmp_path / "calls"
    env = dict(os.environ, PATH=f"{tmp_path}:{os.environ['PATH']}", SCENARIO=scenario,
               CALLS=str(calls), PROBED=str(tmp_path / "probed"))

    result = subprocess.run(["bash", str(SCRIPT)], env=env, capture_output=True, text=True, timeout=10)

    assert result.returncode == (0 if scenario == "reset" else 1)
    assert message in result.stdout + result.stderr
    history = calls.read_text().splitlines()
    assert history.count("curl") == attempts
    assert ("exec smoke-container id -u" in history) == (scenario == "reset")
    assert ("fixture container diagnostics" in result.stderr) == (scenario != "reset")
    assert history[-1] == "rm -f smoke-container"
