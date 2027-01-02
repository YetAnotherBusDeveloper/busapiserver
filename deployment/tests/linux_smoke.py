"""Linux CI: run the actual archive, unpack, wheel installation and relocated interpreter."""

import hashlib
import os
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

from deployment.engine.run import bundle, git, version_contract
from deployment.launcher.release import prepare


def main():
    head = git("rev-parse", "HEAD").decode().strip()
    version_contract(head)
    with TemporaryDirectory() as temp:
        root = Path(temp)
        archive = root / "bootstrap.gz"
        content = bundle(head)[1]
        archive.write_bytes(content)
        prepare(root, head, archive, hashlib.sha256(content).hexdigest())
        installed = root / "releases" / head
        subprocess.run(
            [
                installed / ".venv/bin/python",
                "-B",
                "-c",
                "import app.main, app.supervisor; "
                "from app.api.legal import get_terms_of_service, get_privacy_policy; "
                "assert get_terms_of_service()['content'] and get_privacy_policy()['content']",
            ],
            cwd=installed,
            env={"PATH": os.defpath, "YABUS_SHARED_DIR": temp},
            check=True,
        )


if __name__ == "__main__":
    main()
