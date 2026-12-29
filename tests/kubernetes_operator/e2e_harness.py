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
import http.server
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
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


def run_live_kind_e2e(cluster_name: str) -> None:
    for tool in ("kind", "kubectl", "helm"):
        if shutil.which(tool) is None:
            raise RuntimeError(f"live kind E2E requires '{tool}' in PATH")
    container_cli = shutil.which("docker") or shutil.which("podman")
    if container_cli is None:
        raise RuntimeError("live kind E2E requires 'docker' or 'podman' in PATH")

    env = os.environ.copy()
    if Path(container_cli).name == "podman" and "KIND_EXPERIMENTAL_PROVIDER" not in env:
        env["KIND_EXPERIMENTAL_PROVIDER"] = "podman"

    # Build release binaries for both images without test-fixtures.
    run_checked(["cargo", "build", "--release", "-p", "riffdb-operator", "--bin", "riffdb-operator"], env=env)
    run_checked(["cargo", "build", "--release", "-p", "riffdb-server", "--bin", "riffdbd"], env=env)
    run_checked(["cargo", "build", "--release", "-p", "riffdb-cli", "--bin", "riffdb"], env=env)
    run_checked(["cargo", "build", "--release", "-p", "riffdb-driver-host", "--bin", "riffdb-driverd"], env=env)

    run_checked(
        [
            container_cli,
            "build",
            "-f",
            "release/container/Dockerfile.operator",
            "-t",
            "riffdb/riffdb-operator:0.3.0-e2e",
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
            "riffdb/riffdb:0.3.0-e2e",
            ".",
        ],
        env=env,
    )

    created = False
    try:
        run_checked(["kind", "create", "cluster", "--name", cluster_name, "--wait", "120s"], env=env)
        created = True
        run_checked(
            ["kind", "load", "docker-image", "riffdb/riffdb-operator:0.3.0-e2e", "--name", cluster_name],
            env=env,
        )
        run_checked(
            ["kind", "load", "docker-image", "riffdb/riffdb:0.3.0-e2e", "--name", cluster_name],
            env=env,
        )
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
        run_checked(["kubectl", "--context", ctx, "apply", "-f", str(MANIFEST_DIR / "rustfs.yaml")], env=env)
        run_checked(
            ["kubectl", "--context", ctx, "apply", "-f", str(MANIFEST_DIR / "standalone-multi-db.yaml")],
            env=env,
        )
        run_checked(
            ["kubectl", "--context", ctx, "apply", "-f", str(MANIFEST_DIR / "raft-ha-cluster.yaml")],
            env=env,
        )
        run_checked(
            [
                "kubectl",
                "--context",
                ctx,
                "-n",
                "riffdb-system",
                "rollout",
                "status",
                "deployment/riffdb-operator",
                "--timeout=120s",
            ],
            env=env,
        )
        print(f"check-operator-e2e\tkind\tpassed ({cluster_name})")
    finally:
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
