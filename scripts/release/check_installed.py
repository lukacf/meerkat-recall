"""Exercise the installed binary on an isolated, migrated local RocksDB store."""
import http.client
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import time


def get(port, path, token=None):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        connection.request("GET", path, headers=headers)
        response = connection.getresponse()
        return response.status, response.read()
    finally:
        connection.close()


def check_server(binary, env, token):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    env.update(ELEPHANT_HOST="127.0.0.1", ELEPHANT_PORT=str(port))
    server = subprocess.Popen([binary, "serve", "--server-only"], env=env, cwd=env["XDG_CONFIG_HOME"])
    try:
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline and server.poll() is None:
            try:
                if get(port, "/v1/health")[0] == 200:
                    break
            except ConnectionRefusedError:
                pass
            time.sleep(0.25)
        else:
            raise RuntimeError("Local server failed to start")
        if get(port, "/v1/readiness")[0] not in (401, 403):
            raise RuntimeError("Readiness accepted an anonymous request")
        status, body = get(port, "/v1/readiness", token)
        if status != 200 or not json.loads(body)["ready"]:
            raise RuntimeError(f"Authenticated server-only readiness failed ({status})")
    finally:
        if server.poll() is None:
            server.terminate()
        try:
            server.wait(timeout=60)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait()
            raise
    if server.returncode != 0:
        raise RuntimeError(f"Server failed to drain ({server.returncode})")
    print("Health, access checks, authenticated readiness and shutdown passed")


def main(binary):
    with tempfile.TemporaryDirectory() as directory:
        secret = Path(directory) / "signing-key"
        token = Path(directory) / "status.token"
        secret.touch(mode=0o600)
        secret.write_text(secrets.token_hex(32))
        env = {
            "PATH": os.environ["PATH"],
            "XDG_CONFIG_HOME": directory,
            "XDG_DATA_HOME": directory,
            "XDG_STATE_HOME": directory,
            "JWT_SECRET_FILE": str(secret),
            "SKIP_AUTH": "false",
            "ELEPHANT_DB": "surreal-db",
            "SURREALDB_URL": f"rocksdb://{directory}/recall-store",
        }
        for _ in range(2):
            subprocess.run([binary, "migrate"], check=True, timeout=120, env=env, cwd=directory)
        subprocess.run(
            [binary, "service-token", "issue", "--secret-file", secret,
             "--global-admin", "--subject", "release-check", "--expires-in", "900",
             "--scope", "read:status", "--output", token],
            check=True, timeout=30, env=env, cwd=directory,
        )
        for _ in range(2):
            check_server(binary, env, token.read_text().strip())


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve())
