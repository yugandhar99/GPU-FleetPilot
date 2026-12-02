"""Single-process deployment launcher with an exclusive volume lock."""

from contextlib import contextmanager 
import fcntl
import os
from pathlib import Path

import uvicorn

from .api import create_app


@contextmanager
def volume_owner(database):
    lock_path = database.with_name(database.name + ".deployment.lock")
    with lock_path.open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("another FleetPilot deployment process owns this database") from None
        yield


def main():
    role = os.environ.get("FLEETPILOT_ROLE", "api")
    database = Path(os.environ.get("FLEETPILOT_DB", "/var/lib/fleetpilot/fleetpilot.sqlite"))
    os.umask(0o077)
    with volume_owner(database):
        uvicorn.run(create_app(database, role=role), host="0.0.0.0", port=8000, workers=1,
                    timeout_graceful_shutdown=125, access_log=False)


if __name__ == "__main__":
    main()
