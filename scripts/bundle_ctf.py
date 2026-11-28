"""Bundle self-contained Condense CTF transform folders under dist/ctf/."""

from __future__ import annotations

import shutil
from pathlib import Path


def main() -> None:
    root = Path(__file__).resolve().parents[1]
    shared_pkg = root / "shared" / "voltguard_core"
    dist_dir = root / "dist" / "ctf"
    if dist_dir.exists():
        shutil.rmtree(dist_dir)

    for name in ("battery_guardrails", "charger_router"):
        src_dir = root / "transforms" / name
        target_dir = dist_dir / name
        target_dir.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src_dir / "main.py", target_dir / "main.py")
        shutil.copy2(src_dir / "requirements.txt", target_dir / "requirements.txt")
        shutil.copytree(shared_pkg, target_dir / "voltguard_core")
        print(f"Bundled Condense CTF package -> {target_dir}")


if __name__ == "__main__":
    main()
