import os
import shlex
import subprocess
from pathlib import Path

from local_ingest.importer import ingest_directory


def load_dotenv(env_path: str = ".env"):
    p = Path(env_path)
    if not p.exists():
        return
    for raw_line in p.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def _ssh_cmd(ssh_key: str) -> list[str]:
    return [
        "ssh", "-i", ssh_key,
        "-o", "BatchMode=yes",
        "-o", "ConnectTimeout=15",
    ]


def pull_from_vm(user: str, ip: str, remote_dir: str, local_dir: Path, ssh_key: str):
    local_dir.mkdir(parents=True, exist_ok=True)
    ssh_str = " ".join(_ssh_cmd(ssh_key))
    cmd = [
        "rsync", "-avz",
        "--include=*.jsonl.gz",
        "--exclude=*.tmp",
        "--exclude=*",
        "-e", ssh_str,
        f"{user}@{ip}:{remote_dir.rstrip('/')}/",
        f"{local_dir}/",
    ]
    subprocess.run(cmd, check=True)


def delete_remote_files(
    user: str,
    ip: str,
    remote_path: str,
    filenames: list[str],
    ssh_key: str | None = None,
):
    if not filenames:
        return

    cmd = ["ssh"]
    if ssh_key:
        cmd += ["-i", ssh_key]
    cmd += [
        f"{user}@{ip}",
        f"cd {shlex.quote(remote_path)} && xargs -0 rm -f",
    ]

    payload = ("\0".join(filenames) + "\0").encode("utf-8")
    subprocess.run(cmd, input=payload, check=True)

def run_vm_sync(targets: list[str] | None = None, dry_run: bool = False):
    load_dotenv(os.getenv("MINER_ENV_FILE", ".env"))

    ssh_key = os.path.expanduser(os.getenv("SSH_KEY", "~/.ssh/google_compute_engine"))
    raw_root = Path(os.getenv("LOCAL_RAW_DIR", "./imports/raw"))

    vm_map = {
        "asia": {
            "exchange": "binance",
            "user": os.getenv("VM_ASIA_USER"),
            "ip": os.getenv("VM_ASIA_IP"),
            "path": os.getenv("VM_ASIA_PATH"),
        },
        "usa": {
            "exchange": "deribit",
            "user": os.getenv("VM_USA_USER"),
            "ip": os.getenv("VM_USA_IP"),
            "path": os.getenv("VM_USA_PATH"),
        },
    }

    selected = targets or ["asia", "usa"]

    for label in selected:
        cfg = vm_map[label]
        if not all([cfg["user"], cfg["ip"], cfg["path"]]):
            print(f"[SKIP] Faltan variables de entorno para VM '{label}' en .env")
            continue

        local_dir = raw_root / label
        print(f"\n=== [{label.upper()} -> {cfg['exchange']}] 1/3 Descargando .jsonl.gz ===")
        pull_from_vm(cfg["user"], cfg["ip"], cfg["path"], local_dir, ssh_key)

        print(f"=== [{label.upper()}] 2/3 Ingestando y verificando en DuckDB ===")
        verified, failed = ingest_directory(cfg["exchange"], local_dir)

        if failed:
            print(f"[AVISO] {len(failed)} archivo(s) fallaron y NO se borraran ni en local ni en VM.")

        if not verified:
            continue

        if dry_run:
            print(f"[DRY-RUN] {len(verified)} archivo(s) verificados. Borrado omitido.")
            continue

        print(f"=== [{label.upper()}] 3/3 Eliminando {len(verified)} archivo(s) verificados ===")
        delete_remote_files(
            cfg["user"], cfg["ip"], cfg["path"], [p.name for p in verified], ssh_key
        )
        for p in verified:
            p.unlink(missing_ok=True)
        print(f"[DONE] [{label.upper()}] Limpieza local y remota completada.")