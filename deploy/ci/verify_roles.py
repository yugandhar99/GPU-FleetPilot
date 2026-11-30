"""Probe each local role image and recover after a synthetic worker crash."""

import subprocess
from time import monotonic, sleep
from uuid import uuid4

import httpx


def docker(*args):
    return subprocess.run(["docker", *args], check=True, text=True, capture_output=True).stdout.strip()


def wait(check, seconds=35):
    until = monotonic() + seconds
    while monotonic() < until:
        try:
            value = check()
            if value:
                return value
        except httpx.HTTPError:
            pass
        sleep(0.25)
    raise TimeoutError("local role did not reach the expected state")


def main():
    for target, role, endpoint in (
        ("scheduler", "scheduler", "/advanced/memory"),
        ("inference-worker", "inference", "/inference/backends"),
        ("recovery-controller", "recovery", "/reliability/accelerators"),
    ):
        volume = docker("volume", "create", f"gpu-fleetpilot-role-check-{uuid4().hex[:12]}")
        container = None
        try:
            container = docker("run", "-d", "--read-only", "--cap-drop", "ALL", "--security-opt",
                               "no-new-privileges", "--tmpfs", "/tmp:rw,noexec,nosuid,nodev,size=32m",
                               "--mount", f"type=volume,source={volume},target=/var/lib/fleetpilot",
                               "-p", "127.0.0.1::8000", f"gpu-fleetpilot:{target}-stage7")
            address = docker("port", container, "8000/tcp")
            with httpx.Client(base_url=f"http://{address}", trust_env=False, timeout=5) as api:
                wait(lambda: api.get("/ready").is_success)
                assert api.get("/ready").json()["role"] == role
                assert docker("exec", container, "id", "-u") == "10001"
                assert api.get(endpoint).is_success
                print(f"{target} ready as UID 10001", flush=True)
                if role == "recovery":
                    job = api.post("/reliability/workloads", json={"tenant": "role-check", "key": "one",
                        "model": "text-small", "prompt_tokens": 16, "output_tokens": 8, "steps": 30,
                        "deadline_ms": 30000}).raise_for_status().json()

                    def status(expected):
                        current = api.get(f"/reliability/workloads/{job['id']}").raise_for_status().json()
                        if current["status"] == "dead_letter":
                            events = api.get("/reliability/failures").raise_for_status().json()
                            raise RuntimeError(f"synthetic workload exhausted recovery: {current!r}; {events!r}")
                        return current if current["status"] == expected else None

                    wait(lambda: status("running"))
                    docker("kill", container)
                    docker("start", container)
                    address = docker("port", container, "8000/tcp")
                    api.base_url = f"http://{address}"
                    result = wait(lambda: status("completed"))
                    assert result["attempt"] == 2 and result["result"]["kind"] == "synthetic"
                    print(f"Synthetic workload resumed after worker restart, attempt 2, "
                          f"recovery {result['recovery_seconds']:.2f} seconds", flush=True)
        finally:
            if container:
                docker("rm", "-f", container)
            docker("volume", "rm", volume)


if __name__ == "__main__":
    main()
