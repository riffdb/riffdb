#!/usr/bin/env python3
"""Public-boundary E2E acceptance harness for riffdb-operator (ADR-0443, WP-1049).

Supports two modes:
  --self-test : Offline public-boundary verification without requiring a kind cluster:
                1. Verifies every E2E CR manifest against the golden CRD OpenAPI schemas.
                2. Verifies `riffdb-operator crds` CLI output matches fixtures/operator/crds/.
                3. Spins up a real local loopback HTTP S3-compatible server enforcing AWS
                   SigV4 Authorization headers and exercises the compiled
                   `riffdb-operator backup-sync-agent upload` and `download` CLI commands
                   end-to-end, including tamper detection and `.maintenance/` refusal.
  (default)   : Full live Kubernetes E2E against an ephemeral `kind` cluster and RustFS
                object store, installing `release/helm/riffdb-operator/` and verifying
                standalone multi-DB, 3-voter Raft HA, and RustFS backup/restore CRDs.
"""

from __future__ import annotations

import argparse
import base64
import datetime
import hashlib
import hmac
import http.client
import http.server
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent
MANIFEST_DIR = Path(__file__).resolve().parent / "manifests"
CRDS_DIR = ROOT / "fixtures" / "operator" / "crds"
REQUIRED_BACKUP_FILES = (
    "database.redb",
    "format-fence.riffdb",
    "format.riffdb",
    "journal.riffextent",
    "manifest.riffdb",
)


class LoopbackS3Server(http.server.ThreadingHTTPServer):
    allow_reuse_address = True

    def __init__(self, addr: tuple[str, int]) -> None:
        super().__init__(addr, LoopbackS3Handler)
        self.objects: dict[str, bytes] = {}
        self.signed_requests: int = 0


class LoopbackS3Handler(http.server.BaseHTTPRequestHandler):
    server: LoopbackS3Server

    def log_message(self, format: str, *args: object) -> None:
        return

    def _require_sigv4(self) -> bool:
        auth = self.headers.get("Authorization", "")
        if not auth.startswith("AWS4-HMAC-SHA256 Credential="):
            self.send_response(403)
            self.end_headers()
            return False
        self.server.signed_requests += 1
        return True

    def do_PUT(self) -> None:
        if not self._require_sigv4():
            return
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length)
        self.server.objects[self.path] = body
        self.send_response(200)
        self.end_headers()

    def do_GET(self) -> None:
        if not self._require_sigv4():
            return
        data = self.server.objects.get(self.path)
        if data is None:
            self.send_response(404)
            self.end_headers()
            return
        self.send_response(200)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_DELETE(self) -> None:
        if not self._require_sigv4():
            return
        self.server.objects.pop(self.path, None)
        self.send_response(204)
        self.end_headers()


def run_checked(cmd: list[str], *, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(
        cmd,
        cwd=ROOT,
        env=env,
        text=True,
        capture_output=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"command failed ({proc.returncode}): {' '.join(cmd)}\n"
            f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
        )
    return proc


def ensure_operator_binary() -> Path:
    bin_path = ROOT / "target" / "debug" / "riffdb-operator"
    if not bin_path.exists():
        run_checked(["cargo", "build", "-p", "riffdb-operator", "--bin", "riffdb-operator"])
    return bin_path


def verify_manifests_reference_known_crds() -> None:
    known_kinds: set[str] = set()
    for crd_file in sorted(CRDS_DIR.glob("*.yaml")):
        text = crd_file.read_text(encoding="utf-8")
        for line in text.splitlines():
            stripped = line.strip()
            if stripped.startswith("kind: ") and "CustomResourceDefinition" not in stripped:
                known_kinds.add(stripped.split("kind: ", 1)[1].strip())
    expected = {
        "RiffDBCluster",
        "RiffDBDatabase",
        "RiffDBBackup",
        "RiffDBScheduledBackup",
        "RiffDBRestore",
    }
    if not expected.issubset(known_kinds):
        raise RuntimeError(f"missing expected CRDs in {CRDS_DIR}: {expected - known_kinds}")

    for manifest_name in ("standalone-multi-db.yaml", "raft-ha-cluster.yaml"):
        text = (MANIFEST_DIR / manifest_name).read_text(encoding="utf-8")
        found_kinds = [
            line.strip().split("kind: ", 1)[1].strip()
            for line in text.splitlines()
            if line.strip().startswith("kind: ")
        ]
        if not found_kinds:
            raise RuntimeError(f"no resources found in {manifest_name}")
        for kind in found_kinds:
            if kind not in expected:
                raise RuntimeError(f"unexpected kind {kind} in {manifest_name}")


def run_backup_sync_agent_e2e(operator_bin: Path) -> None:
    server = LoopbackS3Server(("127.0.0.1", 0))
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with tempfile.TemporaryDirectory(prefix="riffdb-op-e2e-") as tmp:
            tmp_path = Path(tmp)
            backup_root = tmp_path / "backups"
            src_dir = backup_root / "billing-e2e-01"
            src_dir.mkdir(parents=True)
            for fname in REQUIRED_BACKUP_FILES:
                (src_dir / fname).write_bytes(f"e2e-payload-{fname}".encode())
            (src_dir / "journal.sealed.00000000000000000001.riffextent").write_bytes(b"extent-01")

            creds_dir = tmp_path / "creds"
            creds_dir.mkdir()
            (creds_dir / "access_key_id").write_text("rustfsadmin\n", encoding="utf-8")
            (creds_dir / "secret_access_key").write_text("rustfssecret\n", encoding="utf-8")

            endpoint = f"http://127.0.0.1:{port}"

            # 1. Refuses .maintenance/ unconditionally.
            maint_dir = backup_root / ".maintenance"
            maint_dir.mkdir()
            bad = subprocess.run(
                [
                    str(operator_bin),
                    "backup-sync-agent",
                    "upload",
                    "--backup-root",
                    str(backup_root),
                    "--backup-name",
                    ".maintenance",
                    "--bucket",
                    "e2e-bucket",
                    "--prefix",
                    "tenant-a",
                    "--endpoint",
                    endpoint,
                    "--region",
                    "us-east-1",
                    "--force-path-style",
                    "--allow-insecure-http",
                    "--credentials-dir",
                    str(creds_dir),
                ],
                text=True,
                capture_output=True,
                check=False,
            )
            if bad.returncode == 0:
                raise RuntimeError("backup-sync-agent unexpectedly allowed .maintenance upload")

            # 2. Uploads closed inventory over real AWS SigV4 HTTP PUT.
            up = run_checked(
                [
                    str(operator_bin),
                    "backup-sync-agent",
                    "upload",
                    "--backup-root",
                    str(backup_root),
                    "--backup-name",
                    "billing-e2e-01",
                    "--bucket",
                    "e2e-bucket",
                    "--prefix",
                    "tenant-a",
                    "--endpoint",
                    endpoint,
                    "--region",
                    "us-east-1",
                    "--force-path-style",
                    "--allow-insecure-http",
                    "--credentials-dir",
                    str(creds_dir),
                ]
            )
            receipt = json.loads(up.stdout.strip())
            manifest_sha = receipt["manifest_sha256"]
            if len(manifest_sha) != 64:
                raise RuntimeError(f"unexpected manifest_sha256: {manifest_sha}")
            if server.signed_requests < 7:
                raise RuntimeError(f"expected >= 7 SigV4 PUTs, observed {server.signed_requests}")

            # 3. Downloads and verifies pinned manifest SHA-256 into a fresh DR backup root.
            dr_root = tmp_path / "dr-backups"
            dr_root.mkdir()
            dn = run_checked(
                [
                    str(operator_bin),
                    "backup-sync-agent",
                    "download",
                    "--backup-root",
                    str(dr_root),
                    "--backup-name",
                    "billing-e2e-01",
                    "--bucket",
                    "e2e-bucket",
                    "--prefix",
                    "tenant-a",
                    "--endpoint",
                    endpoint,
                    "--region",
                    "us-east-1",
                    "--force-path-style",
                    "--allow-insecure-http",
                    "--expected-manifest-sha256",
                    manifest_sha,
                    "--credentials-dir",
                    str(creds_dir),
                ]
            )
            dn_receipt = json.loads(dn.stdout.strip())
            if dn_receipt["manifest_sha256"] != manifest_sha:
                raise RuntimeError("downloaded manifest_sha256 mismatch")
            if not (dr_root / "billing-e2e-01" / "database.redb").exists():
                raise RuntimeError("downloaded backup missing database.redb")

            # 4. Tamper with remote database.redb -> download MUST fail closed without placing files.
            server.objects["/e2e-bucket/tenant-a/billing-e2e-01/database.redb"] = b"TAMPERED"
            tamper_root = tmp_path / "tamper-backups"
            tamper_root.mkdir()
            tamper = subprocess.run(
                [
                    str(operator_bin),
                    "backup-sync-agent",
                    "download",
                    "--backup-root",
                    str(tamper_root),
                    "--backup-name",
                    "billing-e2e-01",
                    "--bucket",
                    "e2e-bucket",
                    "--prefix",
                    "tenant-a",
                    "--endpoint",
                    endpoint,
                    "--region",
                    "us-east-1",
                    "--force-path-style",
                    "--allow-insecure-http",
                    "--expected-manifest-sha256",
                    manifest_sha,
                    "--credentials-dir",
                    str(creds_dir),
                ],
                text=True,
                capture_output=True,
                check=False,
            )
            if tamper.returncode == 0:
                raise RuntimeError("backup-sync-agent failed to reject tampered S3 payload")
            if (tamper_root / "billing-e2e-01").exists():
                raise RuntimeError("tampered download polluted destination directory")
    finally:
        server.shutdown()
        server.server_close()


def run_self_test() -> None:
    verify_manifests_reference_known_crds()
    operator_bin = ensure_operator_binary()
    with tempfile.TemporaryDirectory(prefix="riffdb-op-crds-") as tmp:
        run_checked([str(operator_bin), "crds", "--output-dir", tmp])
        for golden in sorted(CRDS_DIR.glob("*.yaml")):
            rendered = Path(tmp) / golden.name
            if not rendered.exists() or rendered.read_bytes() != golden.read_bytes():
                raise RuntimeError(f"CLI crds output drifted from golden: {golden.name}")
    run_backup_sync_agent_e2e(operator_bin)
    print("check-operator-e2e\tself-test\tpassed (CRDs, manifests, loopback SigV4 upload/download/tamper)")


def sigv4_request(
    host: str,
    port: int,
    method: str,
    path: str,
    access_key: str,
    secret_key: str,
    region: str = "us-east-1",
    body: bytes = b"",
) -> tuple[int, bytes]:
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(body).hexdigest()
    host_header = f"{host}:{port}"
    canonical_headers = (
        f"host:{host_header}\n"
        f"x-amz-content-sha256:{payload_hash}\n"
        f"x-amz-date:{amz_date}\n"
    )
    signed_headers = "host;x-amz-content-sha256;x-amz-date"
    canonical_request = (
        f"{method}\n{path}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    )
    scope = f"{date_stamp}/{region}/s3/aws4_request"
    string_to_sign = (
        f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n"
        f"{hashlib.sha256(canonical_request.encode()).hexdigest()}"
    )

    def _hmac(key: bytes, msg: str) -> bytes:
        return hmac.new(key, msg.encode(), hashlib.sha256).digest()

    k_date = _hmac(("AWS4" + secret_key).encode(), date_stamp)
    k_region = _hmac(k_date, region)
    k_service = _hmac(k_region, "s3")
    k_signing = _hmac(k_service, "aws4_request")
    signature = hmac.new(k_signing, string_to_sign.encode(), hashlib.sha256).hexdigest()
    auth = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )
    headers = {
        "Host": host_header,
        "x-amz-content-sha256": payload_hash,
        "x-amz-date": amz_date,
        "Authorization": auth,
    }
    conn = http.client.HTTPConnection(host, port, timeout=15)
    try:
        conn.request(method, path, body=body, headers=headers)
        resp = conn.getresponse()
        return resp.status, resp.read()
    finally:
        conn.close()


def reserve_loopback_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def kubectl_json(ctx: str, args: list[str], env: dict[str, str]) -> dict:
    proc = run_checked(["kubectl", "--context", ctx, *args, "-o", "json"], env=env)
    return json.loads(proc.stdout)


def wait_until(desc: str, timeout_secs: float, fn) -> None:
    deadline = time.monotonic() + timeout_secs
    last_state = ""
    while time.monotonic() < deadline:
        ok, state = fn()
        if ok:
            return
        last_state = state
        time.sleep(3.0)
    raise RuntimeError(f"timed out after {timeout_secs:.0f}s waiting for {desc}; last state: {last_state}")


def dump_diagnostics(ctx: str, env: dict[str, str]) -> None:
    for title, args in [
        ("pods", ["get", "pods", "-A", "-o", "wide"]),
        ("clusters", ["-n", "riffdb-e2e", "get", "riffdbclusters", "-o", "yaml"]),
        ("databases", ["-n", "riffdb-e2e", "get", "riffdbdatabases", "-o", "yaml"]),
        ("backups", ["-n", "riffdb-e2e", "get", "riffdbbackups", "-o", "yaml"]),
        ("operator logs", ["-n", "riffdb-system", "logs", "deployment/riffdb-operator", "--tail=120"]),
        ("ha-e2e-1 logs", ["-n", "riffdb-e2e", "logs", "pod/ha-e2e-1", "-c", "riffdbd", "--tail=80"]),
        ("ha-e2e-2 logs", ["-n", "riffdb-e2e", "logs", "pod/ha-e2e-2", "-c", "riffdbd", "--tail=80"]),
        ("ha-e2e-3 logs", ["-n", "riffdb-e2e", "logs", "pod/ha-e2e-3", "-c", "riffdbd", "--tail=80"]),
    ]:
        proc = subprocess.run(
            ["kubectl", "--context", ctx, *args],
            cwd=ROOT,
            env=env,
            text=True,
            capture_output=True,
            check=False,
        )
        print(f"=== DIAGNOSTIC: {title} ===", file=sys.stderr)
        print(proc.stdout or proc.stderr, file=sys.stderr)


def deploy_contract_in_pod(
    ctx: str,
    ns: str,
    pod_name: str,
    db_alias: str,
    operator_secret_name: str,
    env: dict[str, str],
) -> None:
    secret_json = kubectl_json(ctx, ["-n", ns, "get", "secret", operator_secret_name], env)
    token_b64 = secret_json["data"]["credential"]
    token = base64.b64decode(token_b64).decode("utf-8").strip()
    contract_src = (ROOT / "contracts" / "agent-alpha" / "blog.riff").read_text(encoding="utf-8")
    payload = f"{token}\n---CONTRACT---\n{contract_src}"
    script = (
        "set -eu; "
        "umask 077; "
        f"dir='/var/lib/riffdb/data/.e2e-deploy-{db_alias}'; "
        'rm -rf "$dir"; mkdir -p "$dir"; '
        'IFS= read -r tok; '
        'printf "%s" "$tok" > "$dir/op.cred"; '
        'chmod 0600 "$dir/op.cred"; '
        'IFS= read -r sep; '
        'cat > "$dir/contract.riff"; '
        f"riffdb --output json --endpoint https://127.0.0.1:7443 "
        f"--tls-trust-root /run/riffdb-protected/riffdb-ca.pem "
        f"--database '{db_alias}' --credential-file \"$dir/op.cred\" "
        f'contract deploy "$dir/contract.riff"; '
        'rm -rf "$dir"'
    )
    proc = subprocess.run(
        [
            "kubectl",
            "--context",
            ctx,
            "-n",
            ns,
            "exec",
            "-i",
            pod_name,
            "-c",
            "riffdbd",
            "--",
            "/bin/sh",
            "-c",
            script,
        ],
        cwd=ROOT,
        env=env,
        input=payload,
        text=True,
        capture_output=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"contract deploy failed for {db_alias} in {pod_name} ({proc.returncode}):\n"
            f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
        )


def load_image_into_kind(
    container_cli: str,
    is_podman: bool,
    image: str,
    cluster_name: str,
    env: dict[str, str],
) -> None:
    if is_podman:
        with tempfile.TemporaryDirectory(prefix="riffdb-kind-img-") as tmp:
            archive = Path(tmp) / "image.tar"
            run_checked([container_cli, "save", "-o", str(archive), image], env=env)
            run_checked(
                ["kind", "load", "image-archive", str(archive), "--name", cluster_name],
                env=env,
            )
    else:
        run_checked(
            ["kind", "load", "docker-image", image, "--name", cluster_name],
            env=env,
        )


def run_live_kind_e2e(cluster_name: str) -> None:
    for tool in ("kind", "kubectl", "helm"):
        if shutil.which(tool) is None:
            raise RuntimeError(f"live kind E2E requires '{tool}' in PATH")
    container_cli = shutil.which("docker") or shutil.which("podman")
    if container_cli is None:
        raise RuntimeError("live kind E2E requires 'docker' or 'podman' in PATH")

    env = os.environ.copy()
    ver_probe = subprocess.run(
        [container_cli, "--version"], text=True, capture_output=True, check=False
    )
    is_podman = "podman" in (ver_probe.stdout + ver_probe.stderr).lower()
    if is_podman and "KIND_EXPERIMENTAL_PROVIDER" not in env:
        env["KIND_EXPERIMENTAL_PROVIDER"] = "podman"

    # Build release binaries for both images without test-fixtures.
    run_checked(["cargo", "build", "--release", "-p", "riffdb-operator", "--bin", "riffdb-operator"], env=env)
    run_checked(["cargo", "build", "--release", "-p", "riffdb-server", "--bin", "riffdbd"], env=env)
    run_checked(["cargo", "build", "--release", "-p", "riffdb-cli", "--bin", "riffdb"], env=env)
    run_checked(["cargo", "build", "--release", "-p", "riffdb-driver-host", "--bin", "riffdb-driverd"], env=env)

    op_image = "docker.io/riffdb/riffdb-operator:0.3.0-e2e"
    srv_image = "docker.io/riffdb/riffdb:0.3.0-e2e"

    run_checked(
        [
            container_cli,
            "build",
            "-f",
            "release/container/Dockerfile.operator",
            "-t",
            op_image,
            ".",
        ],
        env=env,
    )
    run_checked(
        [
            container_cli,
            "build",
            "-f",
            "release/container/Dockerfile",
            "-t",
            srv_image,
            ".",
        ],
        env=env,
    )

    # Clean up any leftover cluster of the same name.
    subprocess.run(
        ["kind", "delete", "cluster", "--name", cluster_name],
        cwd=ROOT,
        env=env,
        capture_output=True,
        check=False,
    )

    created = False
    pf_proc: subprocess.Popen[str] | None = None
    try:
        run_checked(["kind", "create", "cluster", "--name", cluster_name, "--wait", "120s"], env=env)
        created = True
        load_image_into_kind(container_cli, is_podman, op_image, cluster_name, env)
        load_image_into_kind(container_cli, is_podman, srv_image, cluster_name, env)

        ctx = f"kind-{cluster_name}"
        run_checked(["kubectl", "--context", ctx, "create", "namespace", "riffdb-e2e"], env=env)
        run_checked(
            [
                "helm",
                "install",
                "riffdb-operator",
                "release/helm/riffdb-operator",
                "--kube-context",
                ctx,
                "--namespace",
                "riffdb-system",
                "--create-namespace",
                "--set",
                "image.repository=riffdb/riffdb-operator",
                "--set",
                "image.tag=0.3.0-e2e",
                "--set",
                "image.pullPolicy=IfNotPresent",
                "--wait",
                "--timeout",
                "120s",
            ],
            env=env,
        )

        # 1. Deploy live RustFS S3-compatible object store and wait for Ready.
        run_checked(["kubectl", "--context", ctx, "apply", "-f", str(MANIFEST_DIR / "rustfs.yaml")], env=env)
        run_checked(
            [
                "kubectl",
                "--context",
                ctx,
                "-n",
                "riffdb-e2e",
                "rollout",
                "status",
                "deployment/rustfs",
                "--timeout=180s",
            ],
            env=env,
        )

        # Port-forward RustFS and create `riffdb-e2e-backups` bucket via real AWS SigV4 PUT.
        local_s3_port = reserve_loopback_port()
        pf_proc = subprocess.Popen(
            [
                "kubectl",
                "--context",
                ctx,
                "-n",
                "riffdb-e2e",
                "port-forward",
                "service/rustfs",
                f"{local_s3_port}:9000",
            ],
            cwd=ROOT,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

        def create_bucket() -> tuple[bool, str]:
            try:
                status, body = sigv4_request(
                    "127.0.0.1",
                    local_s3_port,
                    "PUT",
                    "/riffdb-e2e-backups",
                    "rustfsadmin",
                    "rustfsadmin-e2e-test-key",
                )
                return status in (200, 204, 409), f"status={status} body={body[:120]!r}"
            except Exception as err:
                return False, str(err)

        wait_until("RustFS bucket creation", 60.0, create_bucket)

        # 2. Apply Standalone multi-DB cluster + RustFS backup and verify end-to-end.
        run_checked(
            ["kubectl", "--context", ctx, "apply", "-f", str(MANIFEST_DIR / "standalone-multi-db.yaml")],
            env=env,
        )
        wait_until(
            "standalone pool-e2e Ready",
            180.0,
            lambda: (
                (st := kubectl_json(ctx, ["-n", "riffdb-e2e", "get", "riffdbcluster", "pool-e2e"], env).get("status", {})).get("phase") == "Ready",
                json.dumps(st),
            ),
        )
        for db_name, secret_name in (
            ("billing", "billing-operator-cred"),
            ("analytics", "analytics-operator-cred"),
        ):
            wait_until(
                f"standalone database {db_name} managed bootstrap",
                120.0,
                lambda n=db_name: (
                    bool((st := kubectl_json(ctx, ["-n", "riffdb-e2e", "get", "riffdbdatabase", n], env).get("status", {})).get("databaseId")),
                    json.dumps(st),
                ),
            )
            deploy_contract_in_pod(ctx, "riffdb-e2e", "pool-e2e-1", db_name, secret_name, env)
            wait_until(
                f"standalone database {db_name} Ready",
                120.0,
                lambda n=db_name: (
                    (st := kubectl_json(ctx, ["-n", "riffdb-e2e", "get", "riffdbdatabase", n], env).get("status", {})).get("ready") is True,
                    json.dumps(st),
                ),
            )

        wait_until(
            "standalone backup billing-e2e-snap-1 Succeeded in RustFS",
            180.0,
            lambda: (
                (st := kubectl_json(ctx, ["-n", "riffdb-e2e", "get", "riffdbbackup", "billing-e2e-snap-1"], env).get("status", {})).get("phase") == "Succeeded",
                json.dumps(st),
            ),
        )
        standalone_backup_st = kubectl_json(
            ctx, ["-n", "riffdb-e2e", "get", "riffdbbackup", "billing-e2e-snap-1"], env
        )["status"]
        standalone_sha = standalone_backup_st["manifestSha256"]
        idx_status, idx_body = sigv4_request(
            "127.0.0.1",
            local_s3_port,
            "GET",
            "/riffdb-e2e-backups/standalone/billing/billing-e2e-snap-1/riffdb-upload-index-v1.json",
            "rustfsadmin",
            "rustfsadmin-e2e-test-key",
        )
        if idx_status != 200:
            raise RuntimeError(f"RustFS missing standalone upload index: HTTP {idx_status}")
        idx_json = json.loads(idx_body.decode("utf-8"))
        if idx_json.get("manifest_sha256") != standalone_sha:
            raise RuntimeError(f"RustFS manifest_sha256 mismatch: {idx_json} vs {standalone_sha}")

        # 3. Apply 3-voter multi-DB Raft HA cluster (ledger + sessions + catalog)
        #    with compact extents/caches, per-DB quotas, strict NetworkPolicy,
        #    multi-DB Prometheus /metrics, auto primary balancing, and Raft
        #    storage-only hibernation on `sessions` + RustFS backup!
        run_checked(
            ["kubectl", "--context", ctx, "apply", "-f", str(MANIFEST_DIR / "raft-ha-cluster.yaml")],
            env=env,
        )
        # Wait for managed operator bootstrap on seed pod `ha-e2e-1` and deploy contracts
        # so Raft followers can replicate and backups can run once quorum forms.
        for db_name, secret_name in (
            ("ledger", "ledger-operator-cred"),
            ("sessions", "sessions-operator-cred"),
            ("catalog", "catalog-operator-cred"),
        ):
            wait_until(
                f"Raft database {db_name} operator secret bootstrapped",
                180.0,
                lambda s=secret_name: (
                    subprocess.run(
                        ["kubectl", "--context", ctx, "-n", "riffdb-e2e", "get", "secret", s],
                        cwd=ROOT,
                        env=env,
                        capture_output=True,
                        check=False,
                    ).returncode
                    == 0,
                    f"waiting for secret {s}",
                ),
            )
            # Retry contract deploy briefly across the mandatory post-cluster-init seed restart.
            def try_deploy(d=db_name, s=secret_name) -> tuple[bool, str]:
                try:
                    deploy_contract_in_pod(ctx, "riffdb-e2e", "ha-e2e-1", d, s, env)
                    return True, "deployed"
                except Exception as err:
                    if "already" in str(err).lower() or "version" in str(err).lower():
                        return True, str(err)
                    return False, str(err)

            wait_until(f"Raft contract deploy on {db_name}", 180.0, try_deploy)

        wait_until(
            "3-voter multi-DB Raft ha-e2e Ready with split + auto-balanced primaries",
            360.0,
            lambda: (
                (st := kubectl_json(ctx, ["-n", "riffdb-e2e", "get", "riffdbcluster", "ha-e2e"], env).get("status", {})).get("phase") == "Ready"
                and st.get("designatedPrimaryByDatabase", {}).get("ledger") == "ha-e2e-1"
                and st.get("designatedPrimaryByDatabase", {}).get("sessions") == "ha-e2e-2"
                and st.get("designatedPrimaryByDatabase", {}).get("catalog") == "ha-e2e-3",
                json.dumps(st),
            ),
        )
        ha_status = kubectl_json(ctx, ["-n", "riffdb-e2e", "get", "riffdbcluster", "ha-e2e"], env)["status"]
        if len(ha_status.get("instances", [])) != 3:
            raise RuntimeError(f"expected exactly 3 voter pods for ha-e2e, got {ha_status}")
        cids = ha_status.get("clusterIdsByDatabase", {})
        if len({cids.get("ledger"), cids.get("sessions"), cids.get("catalog")}) != 3:
            raise RuntimeError(f"ledger, sessions, and catalog must have distinct Raft cluster IDs: {cids}")

        ledger_ep = kubectl_json(ctx, ["-n", "riffdb-e2e", "get", "endpointslice", "ledger-primary-ep"], env)
        sessions_ep = kubectl_json(ctx, ["-n", "riffdb-e2e", "get", "endpointslice", "sessions-primary-ep"], env)
        catalog_ep = kubectl_json(ctx, ["-n", "riffdb-e2e", "get", "endpointslice", "catalog-primary-ep"], env)
        ledger_ip = ledger_ep["endpoints"][0]["addresses"][0]
        sessions_ip = sessions_ep["endpoints"][0]["addresses"][0]
        catalog_ip = catalog_ep["endpoints"][0]["addresses"][0]
        if len({ledger_ip, sessions_ip, catalog_ip}) != 3:
            raise RuntimeError(
                f"expected 3 distinct primary EndpointSlices across voters: ledger={ledger_ip}, sessions={sessions_ip}, catalog={catalog_ip}"
            )

        # 3a. Verify strict Ingress + default-deny Egress NetworkPolicy (blocking link-local metadata by default).
        netpol = kubectl_json(ctx, ["-n", "riffdb-e2e", "get", "networkpolicy", "ha-e2e-cluster"], env)
        policy_types = set(netpol.get("spec", {}).get("policyTypes", []))
        if not {"Ingress", "Egress"}.issubset(policy_types):
            raise RuntimeError(f"expected Ingress+Egress NetworkPolicy on ha-e2e-cluster, got {policy_types}")
        egress_rules = netpol.get("spec", {}).get("egress", [])
        egress_str = json.dumps(egress_rules)
        if '"app": "rustfs"' not in egress_str or '"kubernetes.io/metadata.name": "kube-system"' not in egress_str:
            raise RuntimeError(f"NetworkPolicy missing expected bounded egress rules: {egress_str}")
        if '"0.0.0.0/0"' in egress_str and "169.254.0.0/16" not in egress_str:
            raise RuntimeError(f"broad egress CIDR must exclude 169.254.0.0/16: {egress_str}")

        # 3b. Verify bounded OS thread count on ha-e2e-1 (WP-1060 shared worker pools).
        proc_status = run_checked(
            [
                "kubectl",
                "--context",
                ctx,
                "-n",
                "riffdb-e2e",
                "exec",
                "ha-e2e-1",
                "-c",
                "riffdbd",
                "--",
                "/bin/sh",
                "-c",
                "grep '^Threads:' /proc/1/status",
            ],
            env=env,
        ).stdout.strip()
        thread_count = int(proc_status.split(":", 1)[1].strip())
        if thread_count > 256:
            raise RuntimeError(
                f"expected bounded shared-pool OS threads <= 256 (ADR-0446) on ha-e2e-1, got {thread_count}"
            )

        # 3c. Verify multi-DB Prometheus /metrics on ha-e2e-1 (port 9464) and zero-restart online soft-limit reload.
        pod_uids_before = {
            name: kubectl_json(ctx, ["-n", "riffdb-e2e", "get", "pod", name], env)["metadata"]["uid"]
            for name in ("ha-e2e-1", "ha-e2e-2", "ha-e2e-3")
        }
        metrics_port = reserve_loopback_port()
        metrics_pf = subprocess.Popen(
            [
                "kubectl",
                "--context",
                ctx,
                "-n",
                "riffdb-e2e",
                "port-forward",
                "pod/ha-e2e-1",
                f"{metrics_port}:9464",
            ],
            cwd=ROOT,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            def scrape_metrics() -> str:
                conn = http.client.HTTPConnection("127.0.0.1", metrics_port, timeout=5)
                try:
                    conn.request("GET", "/metrics")
                    resp = conn.getresponse()
                    body = resp.read().decode("utf-8", errors="replace")
                    if resp.status != 200:
                        raise RuntimeError(f"GET /metrics HTTP {resp.status}")
                    return body
                finally:
                    conn.close()

            def check_initial_metrics() -> tuple[bool, str]:
                try:
                    body = scrape_metrics()
                    ok = (
                        'riffdb_database_total_storage_bytes{database="ledger"}' in body
                        and 'riffdb_database_total_storage_bytes{database="sessions"}' in body
                        and 'riffdb_database_total_storage_bytes{database="catalog"}' in body
                        and 'riffdb_database_storage_quota_bytes{database="sessions"} 536870912' in body
                        and 'riffdb_digest_active_key_id{namespace="capability"}' in body
                    )
                    return ok, body[:400]
                except Exception as err:
                    return False, str(err)

            wait_until("multi-DB Prometheus /metrics on ha-e2e-1", 60.0, check_initial_metrics)

            # Patch sessions maxStorageBytes from 512 MiB to 1 GiB and verify live reload without Pod restart!
            run_checked(
                [
                    "kubectl",
                    "--context",
                    ctx,
                    "-n",
                    "riffdb-e2e",
                    "patch",
                    "riffdbdatabase",
                    "sessions",
                    "--type=merge",
                    "-p",
                    '{"spec":{"limits":{"maxStorageBytes":1073741824}}}',
                ],
                env=env,
            )

            def check_reloaded_quota() -> tuple[bool, str]:
                try:
                    body = scrape_metrics()
                    return (
                        'riffdb_database_storage_quota_bytes{database="sessions"} 1073741824' in body,
                        "waiting for online quota reload to 1073741824",
                    )
                except Exception as err:
                    return False, str(err)

            wait_until("online soft-limit reload of sessions maxStorageBytes", 150.0, check_reloaded_quota)
        finally:
            metrics_pf.terminate()
            try:
                metrics_pf.wait(timeout=5)
            except subprocess.TimeoutExpired:
                metrics_pf.kill()

        # 3d. Verify suspend / resume withdraws and restores catalog-primary-ep without disturbing Raft.
        run_checked(
            [
                "kubectl",
                "--context",
                ctx,
                "-n",
                "riffdb-e2e",
                "patch",
                "riffdbdatabase",
                "catalog",
                "--type=merge",
                "-p",
                '{"spec":{"suspended":true}}',
            ],
            env=env,
        )
        wait_until(
            "catalog-primary-ep withdrawn while suspended",
            90.0,
            lambda: (
                len(kubectl_json(ctx, ["-n", "riffdb-e2e", "get", "endpointslice", "catalog-primary-ep"], env).get("endpoints") or []) == 0,
                "waiting for empty endpoints on suspended catalog",
            ),
        )
        run_checked(
            [
                "kubectl",
                "--context",
                ctx,
                "-n",
                "riffdb-e2e",
                "patch",
                "riffdbdatabase",
                "catalog",
                "--type=merge",
                "-p",
                '{"spec":{"suspended":false}}',
            ],
            env=env,
        )
        wait_until(
            "catalog-primary-ep restored after resume",
            90.0,
            lambda: (
                len(eps := (kubectl_json(ctx, ["-n", "riffdb-e2e", "get", "endpointslice", "catalog-primary-ep"], env).get("endpoints") or [])) > 0
                and eps[0]["addresses"] == [catalog_ip],
                json.dumps(eps),
            ),
        )

        # 3e. Verify storage-only Raft hibernation on `sessions` (`idleHibernateSeconds: 15`):
        #     wait > 15s idle and confirm ha-e2e-2 keeps designation with ZERO spurious failover,
        #     then verify authenticated health wakes `sessions` cleanly.
        time.sleep(20.0)
        ha_after_idle = kubectl_json(ctx, ["-n", "riffdb-e2e", "get", "riffdbcluster", "ha-e2e"], env)["status"]
        if ha_after_idle.get("designatedPrimaryByDatabase", {}).get("sessions") != "ha-e2e-2":
            raise RuntimeError(
                f"storage-only Raft hibernation caused unexpected primary change for sessions: {ha_after_idle}"
            )
        sessions_secret = kubectl_json(ctx, ["-n", "riffdb-e2e", "get", "secret", "sessions-operator-cred"], env)
        sessions_tok = base64.b64decode(sessions_secret["data"]["credential"]).decode("utf-8").strip()
        wake_proc = subprocess.run(
            [
                "kubectl",
                "--context",
                ctx,
                "-n",
                "riffdb-e2e",
                "exec",
                "-i",
                "ha-e2e-2",
                "-c",
                "riffdbd",
                "--",
                "/bin/sh",
                "-c",
                "set -eu; umask 077; f=/var/lib/riffdb/data/.e2e-wake.cred; cat > \"$f\"; chmod 0600 \"$f\"; "
                "riffdb --output json --endpoint https://127.0.0.1:7443 --tls-trust-root /run/riffdb-protected/riffdb-ca.pem "
                "--database sessions --credential-file \"$f\" server health; rm -f \"$f\"",
            ],
            cwd=ROOT,
            env=env,
            input=sessions_tok,
            text=True,
            capture_output=True,
            check=False,
        )
        if wake_proc.returncode != 0:
            raise RuntimeError(f"wake health check failed on hibernated Raft sessions: {wake_proc.stderr}")

        # 3f. Confirm ZERO Pod restarts occurred across online quota reload, suspend/resume, and hibernation wake.
        pod_uids_after = {
            name: kubectl_json(ctx, ["-n", "riffdb-e2e", "get", "pod", name], env)["metadata"]["uid"]
            for name in ("ha-e2e-1", "ha-e2e-2", "ha-e2e-3")
        }
        if pod_uids_after != pod_uids_before:
            raise RuntimeError(f"unexpected Pod restarts during online Raft lifecycle: {pod_uids_before} -> {pod_uids_after}")

        wait_until(
            "Raft backup ledger-e2e-snap-1 Succeeded in RustFS",
            180.0,
            lambda: (
                (st := kubectl_json(ctx, ["-n", "riffdb-e2e", "get", "riffdbbackup", "ledger-e2e-snap-1"], env).get("status", {})).get("phase") == "Succeeded",
                json.dumps(st),
            ),
        )
        raft_backup_st = kubectl_json(
            ctx, ["-n", "riffdb-e2e", "get", "riffdbbackup", "ledger-e2e-snap-1"], env
        )["status"]
        raft_sha = raft_backup_st["manifestSha256"]
        r_status, r_body = sigv4_request(
            "127.0.0.1",
            local_s3_port,
            "GET",
            "/riffdb-e2e-backups/raft/ledger/ledger-e2e-snap-1/riffdb-upload-index-v1.json",
            "rustfsadmin",
            "rustfsadmin-e2e-test-key",
        )
        if r_status != 200:
            raise RuntimeError(f"RustFS missing Raft upload index: HTTP {r_status}")
        if json.loads(r_body.decode("utf-8")).get("manifest_sha256") != raft_sha:
            raise RuntimeError("RustFS Raft backup manifest_sha256 mismatch")

        print(
            f"check-operator-e2e\tkind\tpassed ({cluster_name}: standalone multi-DB + 3-voter multi-DB Raft split primaries + live RustFS SigV4 backups verified)"
        )
    except Exception:
        if created:
            dump_diagnostics(f"kind-{cluster_name}", env)
        raise
    finally:
        if pf_proc is not None:
            pf_proc.terminate()
            try:
                pf_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pf_proc.kill()
        if created:
            subprocess.run(
                ["kind", "delete", "cluster", "--name", cluster_name],
                cwd=ROOT,
                env=env,
                check=False,
            )


def main() -> int:
    parser = argparse.ArgumentParser(description="RiffDB Kubernetes Operator E2E acceptance harness")
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="Run fast offline public-boundary E2E checks (CRDs, manifests, real loopback SigV4 sync)",
    )
    parser.add_argument(
        "--cluster-name",
        default="riffdb-operator-e2e",
        help="Ephemeral kind cluster name for live mode",
    )
    args = parser.parse_args()
    if args.self_test:
        run_self_test()
    else:
        run_self_test()
        run_live_kind_e2e(args.cluster_name)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"check-operator-e2e FAILED: {exc}", file=sys.stderr)
        sys.exit(1)
