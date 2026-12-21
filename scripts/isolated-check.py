"""Run real dependency suites or a cold MySQL + single-node MinIO recovery drill."""

import argparse
import os
import re
import secrets
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from contextlib import contextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


@contextmanager
def stack(work, name, env, kafka=False, objects=None):
    # Kafka advertises its host port in metadata; other ports can be assigned by Docker.
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    override = work / f"{name}.yaml"
    override.write_text(f"""services:
  mysql:
    ports: !override ["127.0.0.1::3306"]
  redis:
    ports: !override ["127.0.0.1::6379"]
  minio:
    ports: !override ["127.0.0.1::9000"]
  kafka:
    ports: !override ["127.0.0.1:{port}:19092"]
    environment:
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka:9092,EXTERNAL://127.0.0.1:{port}
  object-archive:
    image: mysql:8.4
    entrypoint: tar
    volumes: [minio-data:/data]
""")
    prefix = [
        "docker",
        "compose",
        "--env-file",
        "/dev/null",
        "-p",
        name,
        "-f",
        str(ROOT / "compose.yaml"),
        "-f",
        str(override),
    ]

    def compose(*args, **kwargs):
        return subprocess.run([*prefix, *args], env=env, check=True, **kwargs)

    def address(service, internal):
        return compose("port", service, internal, capture_output=True, text=True).stdout.strip()

    try:
        if objects is not None:
            with objects.open("rb") as f:
                compose(
                    "run",
                    "--no-deps",
                    "--rm",
                    "-T",
                    "object-archive",
                    "-C",
                    "/data",
                    "-xf",
                    "-",
                    stdin=f,
                )
        deps = ["mysql", "redis", "minio"]
        if kafka:
            deps.append("kafka")
        compose("up", "-d", "--wait", "--wait-timeout", "180", *deps)
        endpoint = "http://" + address("minio", "9000")
        for _ in range(60):
            try:
                with urllib.request.urlopen(endpoint + "/minio/health/ready", timeout=2):
                    break
            except OSError:
                time.sleep(1)
        else:
            raise RuntimeError("MinIO readiness timed out")
        sql = address("mysql", "3306")
        settings = dict(
            env,
            REDIS_ADDR=address("redis", "6379"),
            S3_ENDPOINT=endpoint,
            KAFKA_BROKERS=f"127.0.0.1:{port}",
            HARBOR_KAFKA_BROKERS=f"127.0.0.1:{port}",
        )
        settings["MYSQL_DSN"] = (
            f"harbor:{env['MYSQL_PASSWORD']}@tcp({sql})/harbor?parseTime=true&loc=UTC&charset=utf8mb4&interpolateParams=true"
        )
        yield compose, settings
    finally:
        compose("down", "-v", "--remove-orphans")


def test(binary, env, name, *required, subtest=None):
    # Test logs can contain session IDs, tokens, or a DSN on dependency failure.
    pattern = f"^{name}$" + (f"/^{subtest}$" if subtest else "")
    p = subprocess.run(
        [binary, "-test.v", "-test.timeout=8m", "-test.run", pattern],
        env=env,
        cwd=ROOT / "internal/im",
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    lines = [line.strip() for line in p.stdout.splitlines()]
    for line in lines:
        if line.startswith(("--- SKIP:", "--- FAIL:")):
            print(line, flush=True)
    if p.returncode or any(line.startswith("--- SKIP:") for line in lines):
        locations = re.findall(r"\b[\w.-]+\.go:\d+\b", p.stdout)
        codes = re.findall(r"\bError \d{3,5} \([A-Z0-9]{5}\)", p.stdout)
        codes.extend(re.findall(r"\[-?\d{1,4}\] [A-Za-z ]+(?=:)", p.stdout))
        if codes:
            print("Dependency error codes:", sorted(set(codes)), flush=True)
        raise RuntimeError(f"{name} failed or skipped at {locations[:8]}")
    for expected in (name, *required):
        if not any(line.startswith(f"--- PASS: {expected} (") for line in lines):
            raise RuntimeError(f"missing PASS for {expected}")
        print(f"PASS {expected}", flush=True)


def integration(work, env, binary, name):
    with stack(work, name, env, kafka=True) as (compose, settings):
        for db in ("harbor_test", "harbor_cleanup_test", "harbor_push_test", "harbor_outbox_test"):
            sql = f"CREATE DATABASE {db}; GRANT ALL ON {db}.* TO 'harbor'@'%';"
            compose(
                "exec",
                "-T",
                "mysql",
                "sh",
                "-c",
                'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot',
                input=sql.encode(),
            )
        dsn = settings["MYSQL_DSN"]
        settings.update(
            HARBOR_INTEGRATION="1",
            HARBOR_ASSISTANT_PYTHON=sys.executable,
            MYSQL_DSN=dsn.replace("/harbor?", "/harbor_test?"),
        )
        test(
            binary,
            settings,
            "TestIntegration",
            "TestIntegration/PythonAssistant",
        )
        test(
            binary,
            dict(settings, HARBOR_DISTRIBUTED="1"),
            "TestIntegration",
            "TestIntegration/KafkaGRPC",
            subtest="KafkaGRPC",
        )
        test(
            binary,
            dict(
                settings, HARBOR_CLEANUP_TEST_DSN=dsn.replace("/harbor?", "/harbor_cleanup_test?")
            ),
            "TestCleanupBatchesIntegration",
        )
        test(
            binary,
            dict(
                settings,
                HARBOR_OUTBOX_TEST="1",
                OUTBOX_TEST_DSN=dsn.replace("/harbor?", "/harbor_outbox_test?"),
            ),
            "TestOutboxDirectIntegration",
        )
        test(
            binary,
            dict(
                settings,
                HARBOR_PUSH_TEST="1",
                MYSQL_DSN=dsn.replace("/harbor?", "/harbor_push_test?"),
            ),
            "TestPushBatchIntegration",
        )


def recovery(work, env, binary, name):
    dump, objects = work / "harbor.sql", work / "objects.tar"
    env["HARBOR_RECOVERY_CLIENT"] = str(work / "client.json")
    archive = ["run", "--no-deps", "--rm", "-T", "object-archive"]
    with stack(work, name + "-source", env) as (compose, settings):
        test(binary, dict(settings, HARBOR_RECOVERY_PHASE="seed"), "TestRecovery")
        # The fixture process has exited. No writers exist across the two backups.
        compose("stop", "minio")
        with dump.open("wb") as f:
            compose(
                "exec",
                "-T",
                "mysql",
                "sh",
                "-c",
                'MYSQL_PWD="$MYSQL_PASSWORD" mysqldump --single-transaction --set-gtid-purged=OFF --no-tablespaces -uharbor harbor',
                stdout=f,
            )
        with objects.open("wb") as f:
            compose(*archive, "-C", "/data", "-cf", "-", ".", stdout=f)
    start = time.monotonic()
    with stack(work, name + "-target", env, objects=objects) as (compose, settings):
        with dump.open("rb") as f:
            compose(
                "exec",
                "-T",
                "mysql",
                "sh",
                "-c",
                'MYSQL_PWD="$MYSQL_PASSWORD" mysql -uharbor harbor',
                stdin=f,
            )
        test(binary, dict(settings, HARBOR_RECOVERY_PHASE="verify"), "TestRecovery")
        print(
            f"PASS joint recovery in {time.monotonic() - start:.2f}s (empty target through verification)",
            flush=True,
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=("integration", "recovery"))
    args = parser.parse_args()
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="harbor-check-") as directory:
        work = Path(directory)
        binary = work / "im.test"
        subprocess.run(
            ["go", "test", "-race", "-c", "-o", binary, "./internal/im"], cwd=ROOT, check=True
        )
        env = {
            k: v
            for k, v in os.environ.items()
            if not k.startswith(
                ("COMPOSE_", "HARBOR_", "S3_", "MYSQL_", "KAFKA_", "REDIS_", "GRPC_", "OUTBOX_")
            )
        }
        for key in (
            "MYSQL_PASSWORD",
            "MYSQL_ROOT_PASSWORD",
            "REDIS_PASSWORD",
            "S3_ACCESS_KEY",
            "S3_SECRET_KEY",
            "GRPC_SERVICE_TOKEN",
        ):
            env[key] = secrets.token_hex(24)
        name = "harbor-check-" + secrets.token_hex(8)
        if args.suite == "integration":
            integration(work, env, binary, name)
        else:
            recovery(work, env, binary, name)


if __name__ == "__main__":
    main()
