"""Run the payout demo or acceptance tests against a fresh, loopback-only PostgreSQL."""

import argparse
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile


def pg_bin() -> Path:
    if location := os.getenv("PG_BIN"):
        return Path(location)
    if ctl := shutil.which("pg_ctl"):
        return Path(ctl).parent
    raise SystemExit("Set PG_BIN to the local PostgreSQL server's bin directory (initdb and pg_ctl).")


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def run(mode: str) -> None:
    bin_dir = pg_bin()
    suffix = ".exe" if os.name == "nt" else ""
    init, ctl = (str(bin_dir / (name + suffix)) for name in ("initdb", "pg_ctl"))
    env = {k: v for k, v in os.environ.items()
           if not k.startswith("PG") and k not in ("GH_TOKEN", "GITHUB_TOKEN")}
    port = free_port()
    password = secrets.token_urlsafe(32)
    root = Path(tempfile.mkdtemp(prefix="payout-replay-"))
    data = root / "data"
    log = root / "postgres.log"
    try:
        with tempfile.NamedTemporaryFile(dir=root, delete=False) as pw:
            pw.write((password + "\n").encode("ascii"))
        try:
            subprocess.run([init, "-D", str(data), "-U", "replay_demo", "-A", "scram-sha-256",
                            "--pwfile", pw.name, "--encoding=UTF8", "--locale=C"],
                           env=env, stdout=subprocess.DEVNULL, check=True)
        finally:
            Path(pw.name).unlink()
        with (data / "postgresql.conf").open("a", encoding="ascii") as config:
            config.write("\nlisten_addresses = '127.0.0.1'\nunix_socket_directories = ''\n"
                         f"port = {port}\ncluster_name = 'payout_replay_demo'\n")
        subprocess.run([ctl, "-D", str(data), "-l", str(log), "-w", "-t", "25", "start"],
                       env=env, check=True)
        cmd = ["go", "test", "-tags=integration", "-count=1", "-v", "./..."] if mode == "test" else ["go", "run", "."]
        if mode in ("bench", "drill"):
            cmd.append(mode)
        subprocess.run(cmd, cwd=Path(__file__).resolve().parents[1],
                       env={**env, "PAYOUT_PORT": str(port), "PGPASSWORD": password,
                            "PAYOUT_PG_CTL": ctl, "PAYOUT_PGDATA": str(data)}, check=True)  # for the crash drill
    finally:
        if (data / "postmaster.pid").exists():
            # If shutdown fails, leave this exact directory for inspection instead of deleting a live cluster.
            subprocess.run([ctl, "-D", str(data), "-w", "-t", "180", "-m", "fast", "stop"], env=env, check=True)
        if log.exists() and sys.exc_info()[0] is not None:
            print(log.read_text(encoding="utf-8", errors="replace")[-2400:], file=sys.stderr)
        shutil.rmtree(root)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("demo", "test", "bench", "drill"))
    try:
        run(parser.parse_args().mode)
    except (subprocess.CalledProcessError, OSError) as exc:
        sys.exit(str(exc))
