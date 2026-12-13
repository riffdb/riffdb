// req: DRV-019, REP-011
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use crate::support::{self, TestResult};

const WORKER_NAMES: [&str; 3] = ["go", "ts", "py"];

pub(crate) struct PolyglotWorkerSummary {
    pub go_completed: i64,
    pub ts_completed: i64,
    pub py_completed: i64,
}

struct ManagedWorker {
    name: &'static str,
    child: Option<Child>,
    stderr_path: PathBuf,
}

pub(crate) struct PolyglotSdkWorkers {
    sync_dir: PathBuf,
    workers: [ManagedWorker; 3],
}

impl Drop for PolyglotSdkWorkers {
    fn drop(&mut self) {
        let _ = fs::write(self.sync_dir.join("stop"), b"stop\n");
        for worker in &mut self.workers {
            if let Some(mut child) = worker.child.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }
}

pub(crate) fn preserve_v1_sdk_artifacts(app_dir: &Path, v1_sdk_dir: &Path) -> TestResult<()> {
    let rel_files = [
        "riffdb.application.lock.json",
        "generated/riffdb.application.exact.json",
        "generated/mcp/tools.json",
        "generated/go/client.go",
        "generated/typescript/client.ts",
        "generated/python/client.py",
    ];
    for rel in rel_files {
        let src = app_dir.join(rel);
        let dst = v1_sdk_dir.join(rel);
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::copy(&src, &dst).map_err(|err| {
            format!(
                "failed copying v1 SDK artifact {} -> {}: {err}",
                src.display(),
                dst.display()
            )
        })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&dst, fs::Permissions::from_mode(0o600))?;
        }
    }
    Ok(())
}

impl PolyglotSdkWorkers {
    pub(crate) fn spawn(
        ws_root: &Path,
        v1_sdk_dir: &Path,
        driver_sock: &Path,
        org_uuid: &str,
    ) -> TestResult<Self> {
        let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .canonicalize()?;
        let sync_dir = ws_root.join("sdk-sync");
        fs::create_dir_all(&sync_dir)?;

        let go_bin = build_go_worker(&repo_root, v1_sdk_dir)?;
        let (ts_runtime, ts_generated, ts_script) =
            prepare_typescript_worker(&repo_root, v1_sdk_dir)?;
        let (py_pkg_dir, py_gen_dir, py_script) =
            prepare_python_worker(&repo_root, ws_root, v1_sdk_dir)?;

        let go_stderr = sync_dir.join("go.stderr");
        let mut go_cmd = Command::new(&go_bin);
        configure_common_worker_env(
            &mut go_cmd,
            driver_sock,
            &sync_dir,
            "go",
            org_uuid,
            &support::uuid_str(3),
            300,
        );
        go_cmd
            .stdout(Stdio::null())
            .stderr(Stdio::from(fs::File::create(&go_stderr)?));
        let go_child = go_cmd
            .spawn()
            .map_err(|e| format!("spawn go worker: {e}"))?;

        let ts_stderr = sync_dir.join("ts.stderr");
        let mut ts_cmd = Command::new("node");
        ts_cmd.arg(&ts_script);
        configure_common_worker_env(
            &mut ts_cmd,
            driver_sock,
            &sync_dir,
            "ts",
            org_uuid,
            &support::uuid_str(4),
            400,
        );
        ts_cmd
            .env("ZDE_TS_RUNTIME", &ts_runtime)
            .env("ZDE_TS_GENERATED", &ts_generated)
            .stdout(Stdio::null())
            .stderr(Stdio::from(fs::File::create(&ts_stderr)?));
        let ts_child = ts_cmd
            .spawn()
            .map_err(|e| format!("spawn node TS worker: {e}"))?;

        let py_stderr = sync_dir.join("py.stderr");
        let python_exe = std::env::var("PYTHON").unwrap_or_else(|_| "python3".to_owned());
        let mut py_cmd = Command::new(&python_exe);
        py_cmd.arg(&py_script);
        configure_common_worker_env(
            &mut py_cmd,
            driver_sock,
            &sync_dir,
            "py",
            org_uuid,
            &support::uuid_str(5),
            500,
        );
        let python_path = std::env::join_paths([py_pkg_dir.as_path(), py_gen_dir.as_path()])?;
        py_cmd
            .env("PYTHONDONTWRITEBYTECODE", "1")
            .env("PYTHONPATH", python_path)
            .stdout(Stdio::null())
            .stderr(Stdio::from(fs::File::create(&py_stderr)?));
        let py_child = py_cmd
            .spawn()
            .map_err(|e| format!("spawn python3 worker: {e}"))?;

        Ok(Self {
            sync_dir,
            workers: [
                ManagedWorker {
                    name: "go",
                    child: Some(go_child),
                    stderr_path: go_stderr,
                },
                ManagedWorker {
                    name: "ts",
                    child: Some(ts_child),
                    stderr_path: ts_stderr,
                },
                ManagedWorker {
                    name: "py",
                    child: Some(py_child),
                    stderr_path: py_stderr,
                },
            ],
        })
    }

    pub(crate) async fn wait_until_ready(&mut self, timeout: Duration) -> TestResult<()> {
        let deadline = Instant::now() + timeout;
        loop {
            self.assert_all_running("startup")?;
            if WORKER_NAMES
                .iter()
                .all(|name| self.sync_dir.join(format!("{name}.ready")).is_file())
            {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(format!(
                    "timed out waiting for Go/TS/Python SDK workers to become ready ({})",
                    self.collect_diagnostics()
                )
                .into());
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    pub(crate) fn assert_all_running(&mut self, stage: &str) -> TestResult<()> {
        for worker in &mut self.workers {
            if let Some(child) = worker.child.as_mut()
                && let Some(status) = child.try_wait()?
            {
                let stderr = fs::read_to_string(&worker.stderr_path).unwrap_or_default();
                let res_json =
                    fs::read_to_string(self.sync_dir.join(format!("{}.result.json", worker.name)))
                        .unwrap_or_default();
                return Err(format!(
                    "SDK worker '{}' exited prematurely during [{stage}] with {status} (result={res_json}, stderr={stderr})",
                    worker.name
                )
                .into());
            }
        }
        Ok(())
    }

    pub(crate) fn read_progress(&self) -> [u64; 3] {
        let mut out = [0_u64; 3];
        for (idx, name) in WORKER_NAMES.iter().enumerate() {
            if let Ok(raw) = fs::read_to_string(self.sync_dir.join(format!("{name}.progress")))
                && let Ok(seq) = raw.trim().parse::<u64>()
            {
                out[idx] = seq;
            }
        }
        out
    }

    pub(crate) async fn wait_for_progress_advance(
        &mut self,
        baseline: [u64; 3],
        delta: u64,
        timeout: Duration,
    ) -> TestResult<()> {
        let deadline = Instant::now() + timeout;
        loop {
            self.assert_all_running("post-switchover-advance")?;
            let current = self.read_progress();
            if current
                .iter()
                .zip(baseline.iter())
                .all(|(cur, base)| *cur >= base.saturating_add(delta))
            {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(format!(
                    "timed out waiting for Go/TS/Python SDK workers to advance +{delta} past {baseline:?}; current={current:?} ({})",
                    self.collect_diagnostics()
                )
                .into());
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    pub(crate) async fn stop_and_verify(
        mut self,
        timeout: Duration,
    ) -> TestResult<PolyglotWorkerSummary> {
        fs::write(self.sync_dir.join("stop"), b"stop\n")?;
        let deadline = Instant::now() + timeout;
        for worker in &mut self.workers {
            let Some(mut child) = worker.child.take() else {
                continue;
            };
            let status = loop {
                if let Some(status) = child.try_wait()? {
                    break status;
                }
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    let stderr = fs::read_to_string(&worker.stderr_path).unwrap_or_default();
                    return Err(format!(
                        "timed out waiting for SDK worker '{}' to stop cleanly (stderr={stderr})",
                        worker.name
                    )
                    .into());
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            };
            if !status.success() {
                let stderr = fs::read_to_string(&worker.stderr_path).unwrap_or_default();
                let res_json =
                    fs::read_to_string(self.sync_dir.join(format!("{}.result.json", worker.name)))
                        .unwrap_or_default();
                return Err(format!(
                    "SDK worker '{}' exited with failure {status}: result={res_json} stderr={stderr}",
                    worker.name
                )
                .into());
            }
        }

        let parse_completed = |name: &str| -> TestResult<i64> {
            let path = self.sync_dir.join(format!("{name}.result.json"));
            let raw = fs::read_to_string(&path)
                .map_err(|e| format!("missing {}: {e}", path.display()))?;
            let val: serde_json::Value = serde_json::from_str(&raw)?;
            let failed = val["failed"].as_u64().ok_or("missing failed count")?;
            if failed != 0 {
                return Err(format!("SDK worker '{name}' reported failures: {raw}").into());
            }
            let completed = val["completed"].as_i64().ok_or("missing completed count")?;
            if completed < 4 {
                return Err(format!(
                    "SDK worker '{name}' completed too few ops ({completed}): {raw}"
                )
                .into());
            }
            Ok(completed)
        };

        Ok(PolyglotWorkerSummary {
            go_completed: parse_completed("go")?,
            ts_completed: parse_completed("ts")?,
            py_completed: parse_completed("py")?,
        })
    }

    fn collect_diagnostics(&self) -> String {
        let mut parts = Vec::new();
        for worker in &self.workers {
            let stderr = fs::read_to_string(&worker.stderr_path).unwrap_or_default();
            parts.push(format!("{}_stderr={:?}", worker.name, stderr));
        }
        parts.join(", ")
    }
}

fn configure_common_worker_env(
    cmd: &mut Command,
    driver_sock: &Path,
    sync_dir: &Path,
    worker_name: &str,
    org_uuid: &str,
    account_uuid: &str,
    initial_balance: i64,
) {
    cmd.env("ZDE_DRIVER_SOCKET", driver_sock)
        .env("ZDE_SYNC_DIR", sync_dir)
        .env("ZDE_WORKER_NAME", worker_name)
        .env("ZDE_ORG_ID", org_uuid)
        .env("ZDE_ACCOUNT_ID", account_uuid)
        .env("ZDE_INITIAL_BALANCE", initial_balance.to_string());
}

fn build_go_worker(repo_root: &Path, v1_sdk_dir: &Path) -> TestResult<PathBuf> {
    let go_runtime_dir = repo_root.join("clients/go/runtime");
    let go_mod = format!(
        "module riffdb.dev/zde-worker\n\ngo 1.24\n\nrequire riffdb.dev/application v0.0.0\n\nreplace riffdb.dev/application => {}\n",
        go_runtime_dir.display()
    );
    fs::write(v1_sdk_dir.join("go.mod"), go_mod)?;

    let worker_dir = v1_sdk_dir.join("cmd/worker");
    fs::create_dir_all(&worker_dir)?;
    let go_main = r#"package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"time"

	generated "riffdb.dev/zde-worker/generated/go"
)

type workerResult struct {
	Completed int64  `json:"completed"`
	Failed    int64  `json:"failed"`
	Error     string `json:"error,omitempty"`
}

func writeAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func writeResult(syncDir, name string, res workerResult) {
	raw, _ := json.Marshal(res)
	_ = writeAtomic(filepath.Join(syncDir, name+".result.json"), raw)
}

func main() {
	sock := os.Getenv("ZDE_DRIVER_SOCKET")
	syncDir := os.Getenv("ZDE_SYNC_DIR")
	workerName := os.Getenv("ZDE_WORKER_NAME")
	orgID := os.Getenv("ZDE_ORG_ID")
	acctID := os.Getenv("ZDE_ACCOUNT_ID")
	initBal, err := strconv.ParseInt(os.Getenv("ZDE_INITIAL_BALANCE"), 10, 64)
	if err != nil {
		fmt.Fprintln(os.Stderr, "invalid ZDE_INITIAL_BALANCE:", err)
		os.Exit(2)
	}

	ctx := context.Background()
	connCtx, cancelConn := context.WithTimeout(ctx, 20*time.Second)
	client, err := generated.Connect(connCtx, sock, "ZdeRole", "default")
	cancelConn()
	if err != nil {
		writeResult(syncDir, workerName, workerResult{Completed: 0, Failed: 1, Error: err.Error()})
		fmt.Fprintln(os.Stderr, "go Connect failed:", err)
		os.Exit(1)
	}
	defer client.Close()

	var completed int64
	for seq := int64(1); ; seq++ {
		reqKey := fmt.Sprintf("%s-credit-%d", workerName, seq)
		expected := initBal + seq

		cmdCtx, cancelCmd := context.WithTimeout(ctx, 25*time.Second)
		cmdRes, err := client.CreditAccount(cmdCtx, generated.CreditAccountInput{
			ReqKey:    reqKey,
			OrgId:     orgID,
			AccountId: acctID,
			Delta:     1,
		})
		cancelCmd()
		if err != nil {
			writeResult(syncDir, workerName, workerResult{Completed: completed, Failed: 1, Error: "CreditAccount: " + err.Error()})
			fmt.Fprintln(os.Stderr, "go CreditAccount failed:", err)
			os.Exit(1)
		}
		credited, ok := generated.IsCreditAccountCredited(cmdRes.Outcome)
		if !ok || credited.Balance != expected {
			msg := fmt.Sprintf("unexpected go CreditAccount outcome (ok=%v, balance=%d, expected=%d)", ok, credited.Balance, expected)
			writeResult(syncDir, workerName, workerResult{Completed: completed, Failed: 1, Error: msg})
			fmt.Fprintln(os.Stderr, msg)
			os.Exit(1)
		}

		qryCtx, cancelQry := context.WithTimeout(ctx, 25*time.Second)
		qryRes, err := client.GetAccount(qryCtx, generated.GetAccountParams{
			OrgId:     orgID,
			AccountId: acctID,
		})
		cancelQry()
		if err != nil {
			writeResult(syncDir, workerName, workerResult{Completed: completed, Failed: 1, Error: "GetAccount: " + err.Error()})
			fmt.Fprintln(os.Stderr, "go GetAccount failed:", err)
			os.Exit(1)
		}
		found, ok := generated.IsGetAccountFound(qryRes.Value)
		if !ok || found.Account.Balance != expected {
			msg := fmt.Sprintf("unexpected go GetAccount value (ok=%v, balance=%d, expected=%d)", ok, found.Account.Balance, expected)
			writeResult(syncDir, workerName, workerResult{Completed: completed, Failed: 1, Error: msg})
			fmt.Fprintln(os.Stderr, msg)
			os.Exit(1)
		}

		completed = seq
		_ = writeAtomic(filepath.Join(syncDir, workerName+".progress"), []byte(strconv.FormatInt(completed, 10)))
		if completed == 2 {
			_ = writeAtomic(filepath.Join(syncDir, workerName+".ready"), []byte("ready\n"))
		}
		if _, err := os.Stat(filepath.Join(syncDir, "stop")); err == nil && completed >= 2 {
			break
		}
		time.Sleep(750 * time.Millisecond)
	}

	writeResult(syncDir, workerName, workerResult{Completed: completed, Failed: 0})
}
"#;
    fs::write(worker_dir.join("main.go"), go_main)?;

    let go_bin = v1_sdk_dir.join("zde-go-worker");
    let default_tmp = std::env::temp_dir();
    let go_cache = std::env::var_os("GOCACHE")
        .map(PathBuf::from)
        .unwrap_or_else(|| default_tmp.join("riffdb-zde-go-cache"));
    let go_path = std::env::var_os("GOPATH")
        .map(PathBuf::from)
        .unwrap_or_else(|| default_tmp.join("riffdb-zde-go-path"));
    fs::create_dir_all(&go_cache)?;
    fs::create_dir_all(&go_path)?;

    let build_out = Command::new("go")
        .current_dir(v1_sdk_dir)
        .env("GOCACHE", &go_cache)
        .env("GOPATH", &go_path)
        .env("GOPROXY", "off")
        .args(["build", "-buildvcs=false", "-o"])
        .arg(&go_bin)
        .arg("./cmd/worker")
        .output()
        .map_err(|e| format!("failed to invoke `go build`: {e}"))?;
    if !build_out.status.success() {
        return Err(format!(
            "go build of ZDE worker failed ({}): {}",
            build_out.status,
            String::from_utf8_lossy(&build_out.stderr)
        )
        .into());
    }
    Ok(go_bin)
}

fn prepare_typescript_worker(
    repo_root: &Path,
    v1_sdk_dir: &Path,
) -> TestResult<(PathBuf, PathBuf, PathBuf)> {
    let ts_runtime = repo_root.join("clients/typescript/runtime/dist/index.js");
    if !ts_runtime.is_file() {
        let npm_out = Command::new("npm")
            .args([
                "--prefix",
                repo_root
                    .join("clients/typescript/runtime")
                    .to_str()
                    .ok_or("utf8")?,
                "run",
                "build",
            ])
            .output()?;
        if !npm_out.status.success() {
            return Err(format!(
                "npm build of TypeScript runtime failed: {}",
                String::from_utf8_lossy(&npm_out.stderr)
            )
            .into());
        }
    }

    let tsc_bin = repo_root.join("clients/typescript/runtime/node_modules/.bin/tsc");
    let ts_dist = v1_sdk_dir.join("ts-dist");
    fs::create_dir_all(&ts_dist)?;
    let tsc_out = Command::new(&tsc_bin)
        .arg(v1_sdk_dir.join("generated/typescript/client.ts"))
        .args([
            "--target",
            "ES2022",
            "--module",
            "NodeNext",
            "--moduleResolution",
            "NodeNext",
            "--strict",
            "--skipLibCheck",
            "--outDir",
        ])
        .arg(&ts_dist)
        .output()
        .map_err(|e| format!("failed to invoke tsc ({}): {e}", tsc_bin.display()))?;
    if !tsc_out.status.success() {
        return Err(format!(
            "tsc compilation of ZDE generated client.ts failed ({}): {}{}",
            tsc_out.status,
            String::from_utf8_lossy(&tsc_out.stdout),
            String::from_utf8_lossy(&tsc_out.stderr)
        )
        .into());
    }

    let ts_script = v1_sdk_dir.join("zde-ts-worker.mjs");
    let script_src = r#"import { existsSync, renameSync, writeFileSync } from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function writeAtomic(targetPath, content) {
  const tmp = `${targetPath}.tmp`;
  writeFileSync(tmp, content);
  renameSync(tmp, targetPath);
}

function writeResult(syncDir, name, payload) {
  writeAtomic(path.join(syncDir, `${name}.result.json`), JSON.stringify(payload));
}

const syncDir = process.env.ZDE_SYNC_DIR;
const workerName = process.env.ZDE_WORKER_NAME;
const sockPath = process.env.ZDE_DRIVER_SOCKET;
const orgId = process.env.ZDE_ORG_ID;
const accountId = process.env.ZDE_ACCOUNT_ID;
const initBal = BigInt(process.env.ZDE_INITIAL_BALANCE);

const runtime = await import(pathToFileURL(process.env.ZDE_TS_RUNTIME).href);
const generated = await import(pathToFileURL(process.env.ZDE_TS_GENERATED).href);
const { DriverApplicationTransport, DriverGeneratedApplicationTransport } = runtime;
const { ZdeSuiteClient, driverIdentity } = generated;

let completed = 0;
let driver;
try {
  driver = await DriverApplicationTransport.connect({
    socketPath: sockPath,
    identity: driverIdentity("ZdeRole", "default"),
  });
  const client = new ZdeSuiteClient(new DriverGeneratedApplicationTransport(driver), 3);

  for (let seq = 1; ; seq += 1) {
    const expected = initBal + BigInt(seq);
    const cmdRes = await client.creditAccount({
      req_key: `${workerName}-credit-${seq}`,
      org_id: orgId,
      account_id: accountId,
      delta: 1n,
    });
    if (cmdRes.outcome.outcome !== "Credited" || cmdRes.outcome.balance !== expected) {
      throw new Error(
        `unexpected TS CreditAccount outcome=${cmdRes.outcome.outcome} balance=${String(cmdRes.outcome.balance)} expected=${String(expected)}`,
      );
    }

    const qryRes = await client.getAccount({
      org_id: orgId,
      account_id: accountId,
    });
    if (qryRes.value.outcome !== "Found" || qryRes.value.account.balance !== expected) {
      throw new Error(
        `unexpected TS GetAccount outcome=${qryRes.value.outcome} expected=${String(expected)}`,
      );
    }

    completed = seq;
    writeAtomic(path.join(syncDir, `${workerName}.progress`), String(completed));
    if (completed === 2) {
      writeAtomic(path.join(syncDir, `${workerName}.ready`), "ready\n");
    }
    if (existsSync(path.join(syncDir, "stop")) && completed >= 2) {
      break;
    }
    await sleep(750);
  }

  writeResult(syncDir, workerName, { completed, failed: 0 });
} catch (error) {
  const message = error instanceof Error ? `${error.name}: ${error.message}` : String(error);
  writeResult(syncDir, workerName, { completed, failed: 1, error: message });
  console.error("TS ZDE worker failed:", message);
  process.exitCode = 1;
} finally {
  if (driver !== undefined) {
    try {
      await driver.shutdown();
    } catch {
      // ignore shutdown race on exit
    }
  }
}
"#;
    fs::write(&ts_script, script_src)?;
    Ok((ts_runtime, ts_dist.join("client.js"), ts_script))
}

fn prepare_python_worker(
    repo_root: &Path,
    ws_root: &Path,
    v1_sdk_dir: &Path,
) -> TestResult<(PathBuf, PathBuf, PathBuf)> {
    let native_lib = locate_or_build_python_native_cdylib(repo_root, ws_root)?;
    let py_pkg_dir = v1_sdk_dir.join("py-pkg");
    let py_app_pkg = py_pkg_dir.join("riffdb_application");
    fs::create_dir_all(&py_app_pkg)?;

    let src_pkg = repo_root.join("clients/python/runtime/src/riffdb_application");
    for file_name in ["__init__.py", "_binding.py", "operator.py"] {
        fs::copy(src_pkg.join(file_name), py_app_pkg.join(file_name))?;
    }
    fs::copy(&native_lib, py_app_pkg.join("_native.so"))?;

    let py_script = v1_sdk_dir.join("zde-py-worker.py");
    let script_src = r#"from __future__ import annotations

import json
import os
from pathlib import Path
import sys
import time
from uuid import UUID

from client import (
    CreditAccountCredited,
    CreditAccountInput,
    GetAccountFound,
    GetAccountParams,
    ZdeSuiteClient,
)
from riffdb_application import (
    AttemptBudget,
    CallMetadata,
    DatabaseAlias,
    SyncApplicationTransport,
)


def write_atomic(path: Path, data: str) -> None:
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(data, encoding="utf-8")
    tmp.replace(path)


def write_result(sync_dir: Path, name: str, payload: dict[str, object]) -> None:
    write_atomic(sync_dir / f"{name}.result.json", json.dumps(payload))


def main() -> int:
    sync_dir = Path(os.environ["ZDE_SYNC_DIR"])
    worker_name = os.environ["ZDE_WORKER_NAME"]
    sock_path = os.environ["ZDE_DRIVER_SOCKET"]
    org_id = UUID(os.environ["ZDE_ORG_ID"])
    account_id = UUID(os.environ["ZDE_ACCOUNT_ID"])
    init_bal = int(os.environ["ZDE_INITIAL_BALANCE"])

    completed = 0
    transport: SyncApplicationTransport | None = None
    try:
        metadata = CallMetadata().with_database(DatabaseAlias("default"))
        transport = SyncApplicationTransport.connect_driver_socket(
            sock_path, metadata, role="ZdeRole"
        )
        client = ZdeSuiteClient(transport, AttemptBudget(3))

        seq = 1
        while True:
            expected = init_bal + seq
            cmd_res = client.credit_account(
                CreditAccountInput(
                    req_key=f"{worker_name}-credit-{seq}",
                    org_id=org_id,
                    account_id=account_id,
                    delta=1,
                )
            )
            if (
                not isinstance(cmd_res.outcome, CreditAccountCredited)
                or cmd_res.outcome.balance != expected
            ):
                raise RuntimeError(
                    f"unexpected Python CreditAccount outcome: {cmd_res.outcome!r} (expected {expected})"
                )

            qry_res = client.get_account(
                GetAccountParams(org_id=org_id, account_id=account_id)
            )
            if (
                not isinstance(qry_res.value, GetAccountFound)
                or qry_res.value.account.balance != expected
            ):
                raise RuntimeError(
                    f"unexpected Python GetAccount value: {qry_res.value!r} (expected {expected})"
                )

            completed = seq
            write_atomic(sync_dir / f"{worker_name}.progress", str(completed))
            if completed == 2:
                write_atomic(sync_dir / f"{worker_name}.ready", "ready\n")
            if (sync_dir / "stop").is_file() and completed >= 2:
                break
            seq += 1
            time.sleep(0.75)

        write_result(sync_dir, worker_name, {"completed": completed, "failed": 0})
        return 0
    except Exception as exc:
        msg = f"{type(exc).__name__}: {exc}"
        write_result(
            sync_dir,
            worker_name,
            {"completed": completed, "failed": 1, "error": msg},
        )
        print(f"Python ZDE worker failed: {msg}", file=sys.stderr)
        return 1
    finally:
        if transport is not None:
            try:
                transport.close()
            except Exception:
                pass


if __name__ == "__main__":
    raise SystemExit(main())
"#;
    fs::write(&py_script, script_src)?;
    Ok((py_pkg_dir, v1_sdk_dir.join("generated/python"), py_script))
}

fn locate_or_build_python_native_cdylib(repo_root: &Path, ws_root: &Path) -> TestResult<PathBuf> {
    let candidate_names = ["lib_native.so", "lib_native.dylib"];
    if let Some(bin_dir) = std::env::var_os(crate::BINARY_DIR_ENV) {
        let dir = PathBuf::from(bin_dir);
        for name in candidate_names {
            let p = dir.join(name);
            if p.is_file() {
                return Ok(p);
            }
        }
    }
    let debug_dir = repo_root.join("target/debug");
    for name in candidate_names {
        let p = debug_dir.join(name);
        if p.is_file() {
            return Ok(p);
        }
    }

    let isolated_target = ws_root.join("py-native-target");
    let cargo_bin = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let build_out = Command::new(cargo_bin)
        .current_dir(repo_root)
        .args([
            "build",
            "--locked",
            "-p",
            "riffdb-client-python-native",
            "--target-dir",
        ])
        .arg(&isolated_target)
        .output()
        .map_err(|e| format!("failed building riffdb-client-python-native: {e}"))?;
    if !build_out.status.success() {
        return Err(format!(
            "cargo build -p riffdb-client-python-native failed ({}): {}",
            build_out.status,
            String::from_utf8_lossy(&build_out.stderr)
        )
        .into());
    }
    for name in candidate_names {
        let p = isolated_target.join("debug").join(name);
        if p.is_file() {
            return Ok(p);
        }
    }
    Err("riffdb-client-python-native did not emit lib_native.{so,dylib}".into())
}
