"""Bundle self-contained Condense CTF folders under dist/ctf/ and 2-file bundles under condense_bundles/."""

from __future__ import annotations

import shutil
from pathlib import Path

_SKIP_PREFIXES = (
    "from __future__",
    "from .",
    "from voltguard_core",
    "from fleet_engine",
    "_HERE =",
    "if not (_HERE",
    "_SHARED =",
    "if _SHARED.",
    "sys.path.insert",
)


def _strip_local_imports(source: str) -> str:
    """Strip future imports, local voltguard_core/fleet_engine imports, and sys.path shims."""
    kept: list[str] = []
    skip_multiline = False
    for line in source.splitlines():
        stripped = line.strip()
        if skip_multiline:
            if ")" in stripped:
                skip_multiline = False
            continue
        if stripped.startswith(_SKIP_PREFIXES):
            if "(" in stripped and ")" not in stripped:
                skip_multiline = True
            continue
        kept.append(line)
    return "\n".join(kept).strip()


def _compose_single_file(header: str, module_paths: list[Path]) -> str:
    parts = [
        f'"""{header} (Auto-generated single-file Condense bundle)."""',
        "",
        "from __future__ import annotations",
        "",
    ]
    for path in module_paths:
        parts.append(f"# === {path.name} ===")
        parts.append(_strip_local_imports(path.read_text(encoding="utf-8")))
        parts.append("")
    return "\n".join(parts).rstrip() + "\n"


def main() -> None:
    root = Path(__file__).resolve().parents[1]
    shared_pkg = root / "shared" / "voltguard_core"

    # 1. Multi-file dist/ctf/ bundles (gitignored local archive)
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
        print(f"Bundled dist/ctf -> {target_dir}")

    # 2. Lean 2-file bundles (main.py + requirements.txt) committed under condense_bundles/
    cb_dir = root / "condense_bundles"
    if cb_dir.exists():
        shutil.rmtree(cb_dir)

    specs: list[tuple[str, str, list[Path], Path]] = [
        (
            "battery_guardrails",
            "VoltGuard Battery Guardrails Condense Custom Transform",
            [
                shared_pkg / "config.py",
                shared_pkg / "schemas.py",
                shared_pkg / "runtime.py",
                shared_pkg / "transport.py",
                shared_pkg / "battery_math.py",
                root / "transforms" / "battery_guardrails" / "main.py",
            ],
            root / "transforms" / "battery_guardrails" / "requirements.txt",
        ),
        (
            "charger_router",
            "VoltGuard Smart Charger Router Condense Custom Transform",
            [
                shared_pkg / "config.py",
                shared_pkg / "schemas.py",
                shared_pkg / "runtime.py",
                shared_pkg / "transport.py",
                shared_pkg / "charger_scoring.py",
                root / "transforms" / "charger_router" / "main.py",
            ],
            root / "transforms" / "charger_router" / "requirements.txt",
        ),
        (
            "voltguard_simulator",
            "VoltGuard EV & Charger Simulator Condense Custom Input",
            [
                shared_pkg / "config.py",
                shared_pkg / "runtime.py",
                shared_pkg / "transport.py",
                root / "simulator" / "fleet_engine.py",
                root / "simulator" / "app.py",
            ],
            root / "simulator" / "requirements.txt",
        ),
    ]

    for name, title, modules, req_path in specs:
        out_dir = cb_dir / name
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "main.py").write_text(_compose_single_file(title, modules), encoding="utf-8")
        shutil.copy2(req_path, out_dir / "requirements.txt")
        if name == "voltguard_simulator":
            dockerfile = (
                "FROM python:3.11-slim\n"
                "WORKDIR /app\n"
                "COPY requirements.txt /app/requirements.txt\n"
                "RUN pip install --no-cache-dir -r /app/requirements.txt\n"
                "COPY main.py /app/main.py\n"
                "ENV PYTHONUNBUFFERED=1\n"
                "ENV TRANSPORT_MODE=kafka\n"
                "ENV SIMULATOR_PORT=8001\n"
                "EXPOSE 8001\n"
                'CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8001"]\n'
            )
        else:
            port = "8081" if name == "battery_guardrails" else "8082"
            dockerfile = (
                "FROM python:3.11-slim\n"
                "WORKDIR /app\n"
                "COPY requirements.txt /app/requirements.txt\n"
                "RUN pip install --no-cache-dir -r /app/requirements.txt\n"
                "COPY main.py /app/main.py\n"
                "ENV PYTHONUNBUFFERED=1\n"
                "ENV TRANSPORT_MODE=kafka\n"
                f"ENV HEALTHZ_PORT={port}\n"
                f"EXPOSE {port}\n"
                'CMD ["python", "main.py"]\n'
            )
        (out_dir / "Dockerfile").write_text(dockerfile, encoding="utf-8")
        print(f"Bundled self-contained Condense package -> {out_dir}")


if __name__ == "__main__":
    main()
