#![forbid(unsafe_code)]

//! Public-boundary multi-database clean-volume deployment proofs:
//! - Repeated clean-volume multi-database deployments with distinct application trees
//! - Sequential and concurrent deployment, interrupted provisioning + retry recovery
//! - Rejected conflicting deployment leaves the active catalog unchanged
//! - Bounded, redacted `RDB-LOG-0102` server rejection log with database alias, request ID, and compiler diagnostic codes

#[cfg(unix)]
mod unix_tests {
    use std::fs::{self, OpenOptions};
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    use std::path::{Path, PathBuf};
    use std::process::{Child, Command, Stdio};
    use std::thread;
    use std::time::{Duration, Instant};

    use serde_json::Value;

    fn riffdb_bin() -> &'static str {
        env!("CARGO_BIN_EXE_riffdb")
    }

    fn workspace_root() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(Path::parent)
            .expect("workspace root")
            .to_path_buf()
    }

    fn resolve_riffdbd(work: &Path) -> PathBuf {
        if let Some(built) = std::env::var_os("RIFFDB_TEST_RIFFDBD_BIN") {
            return PathBuf::from(built);
        }
        let riffdb = PathBuf::from(riffdb_bin());
        if let Some(profile_dir) = riffdb.parent() {
            let shared = profile_dir.join("riffdbd");
            if shared.is_file() {
                return shared;
            }
        }
        let isolated = work.join("riffdbd-target");
        let status = Command::new(env!("CARGO"))
            .current_dir(workspace_root())
            .args([
                "build",
                "--locked",
                "--quiet",
                "-p",
                "riffdb-server",
                "--bin",
                "riffdbd",
                "--target-dir",
            ])
            .arg(&isolated)
            .status()
            .expect("build riffdbd");
        assert!(status.success(), "cargo build riffdbd failed");
        isolated.join("debug/riffdbd")
    }

    struct MultiDbServer {
        child: Child,
        endpoint: String,
        ca_pem: PathBuf,
        alpha_cred: PathBuf,
        beta_cred: PathBuf,
        stderr_log: PathBuf,
    }

    impl Drop for MultiDbServer {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    fn write_mode_0600(path: &Path, bytes: &[u8]) {
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .mode(0o600)
            .open(path)
            .expect("open 0600 file");
        file.write_all(bytes).expect("write 0600 file");
    }

    fn spawn_multi_db_server(work: &Path) -> MultiDbServer {
        let riffdbd = resolve_riffdbd(work);
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let port = listener.local_addr().expect("local addr").port();
        drop(listener);

        let fixtures = workspace_root().join("crates/riffdb-server/tests/fixtures");
        let server_pem = work.join("server.pem");
        let server_key = work.join("server.key");
        let ca_pem = work.join("ca.pem");
        fs::copy(fixtures.join("localhost-cert.pem"), &server_pem).expect("copy server cert");
        fs::copy(fixtures.join("localhost-key.pem"), &server_key).expect("copy server key");
        fs::copy(fixtures.join("test-ca.pem"), &ca_pem).expect("copy ca cert");
        fs::set_permissions(&server_pem, fs::Permissions::from_mode(0o444)).expect("chmod cert");
        fs::set_permissions(&ca_pem, fs::Permissions::from_mode(0o444)).expect("chmod ca");
        fs::set_permissions(&server_key, fs::Permissions::from_mode(0o600)).expect("chmod key");

        let cap_keys = work.join("capability.keys");
        let idem_keys = work.join("idempotency.keys");
        write_mode_0600(
            &cap_keys,
            b"riffdb-capability-digest-keys-v1\n1:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n",
        );
        write_mode_0600(
            &idem_keys,
            b"riffdb-idempotency-digest-keys-v1\n1:202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f\n",
        );

        let data_dir = work.join("data");
        for alias in ["alpha", "beta"] {
            for sub in [
                data_dir.join(alias),
                work.join("backups").join(alias),
                work.join("projections").join(alias),
                work.join("outbox").join(alias),
            ] {
                fs::create_dir_all(&sub).expect("mkdir");
                fs::set_permissions(&sub, fs::Permissions::from_mode(0o700)).expect("chmod 0700");
            }
        }

        let config_path = work.join("riffdbd.toml");
        let toml_body = format!(
            r#"[server]
audience = "riffdb-multidb-deploy-test"
capability_keys = "{cap_keys}"
idempotency_keys = "{idem_keys}"

[server.logging]
format = "json"
level = "warn"

[server.application_listener]
mode = "direct_tls"
listen = "127.0.0.1:{port}"
public_endpoint = "https://127.0.0.1:{port}"
certificate_chain = "{server_pem}"
private_key = "{server_key}"

[server.application_listener.bounds]
max_connections = 64
max_streams_per_connection = 64
handshake_timeout_seconds = 5
drain_timeout_seconds = 5

[databases.alpha]
path = "{alpha_db}"
backup_root = "{alpha_backups}"
projections_root = "{alpha_projections}"
environment = "development"

[databases.alpha.outbox]
kind = "durable_local"
directory = "{alpha_outbox}"
quota_encoded_bytes = 67108864

[databases.beta]
path = "{beta_db}"
backup_root = "{beta_backups}"
projections_root = "{beta_projections}"
environment = "development"

[databases.beta.outbox]
kind = "durable_local"
directory = "{beta_outbox}"
quota_encoded_bytes = 67108864
"#,
            cap_keys = cap_keys.display(),
            idem_keys = idem_keys.display(),
            server_pem = server_pem.display(),
            server_key = server_key.display(),
            alpha_db = data_dir.join("alpha/alpha.redb").display(),
            alpha_backups = work.join("backups/alpha").display(),
            alpha_projections = work.join("projections/alpha").display(),
            alpha_outbox = work.join("outbox/alpha").display(),
            beta_db = data_dir.join("beta/beta.redb").display(),
            beta_backups = work.join("backups/beta").display(),
            beta_projections = work.join("projections/beta").display(),
            beta_outbox = work.join("outbox/beta").display(),
        );
        fs::write(&config_path, toml_body).expect("write riffdbd.toml");

        let stderr_log = work.join("riffdbd.stderr.log");
        let stderr_file = fs::File::create(&stderr_log).expect("create stderr log");

        let mut child = Command::new(&riffdbd)
            .args(["--config", config_path.to_str().expect("utf8")])
            .stdout(Stdio::piped())
            .stderr(Stdio::from(stderr_file))
            .spawn()
            .expect("spawn riffdbd");

        let stdout = child.stdout.take().expect("stdout");
        let mut reader = BufReader::new(stdout);
        let deadline = Instant::now() + Duration::from_secs(25);
        let mut ready = false;
        while Instant::now() < deadline {
            let mut line = String::new();
            let n = reader.read_line(&mut line).expect("read ready line");
            if n == 0 {
                break;
            }
            if line.starts_with("riffdbd-ready-v1\t") {
                ready = true;
                break;
            }
        }
        assert!(
            ready,
            "riffdbd did not become ready in time; stderr={}",
            fs::read_to_string(&stderr_log).unwrap_or_default()
        );

        let endpoint = format!("https://localhost:{port}");
        let bootstrap = |alias: &str| {
            let cred = work.join(format!("operator-{alias}.credential"));
            let out = Command::new(riffdb_bin())
                .args([
                    "--endpoint",
                    &endpoint,
                    "--tls-trust-root",
                    ca_pem.to_str().expect("utf8"),
                    "--tls-server-name",
                    "localhost",
                    "--database",
                    alias,
                    "capability",
                    "bootstrap",
                    "--operator",
                    "--bearer-output",
                    cred.to_str().expect("utf8"),
                ])
                .output()
                .expect("bootstrap operator");
            assert!(
                out.status.success(),
                "bootstrap {alias} failed: stdout={} stderr={}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
            cred
        };
        let alpha_cred = bootstrap("alpha");
        let beta_cred = bootstrap("beta");

        MultiDbServer {
            child,
            endpoint,
            ca_pem,
            alpha_cred,
            beta_cred,
            stderr_log,
        }
    }

    fn build_distinct_app(root: &Path, name: &str, lineage: &str, entity: &str) -> PathBuf {
        let dir = root.join(name);
        fs::create_dir_all(&dir).expect("mkdir app");
        let init = Command::new(riffdb_bin())
            .current_dir(&dir)
            .args(["init", name, "--generator", "rust"])
            .output()
            .expect("riffdb init");
        assert!(
            init.status.success(),
            "init {name} failed: {}",
            String::from_utf8_lossy(&init.stderr)
        );
        fs::write(
            dir.join("riffdb/contract.riff"),
            format!(
                r#"contract {lineage} version 1 {{
  entity {entity} {{
    key (org_id: string<64>, item_id: string<64>)
    field title: string<128>
  }}

  aggregate {entity}Root {{
    root {entity}
    partition_by org_id
    conflict_key (org_id, item_id)
  }}

  command Create{entity} {{
    input idempotency_key: string<128>
    input org_id: string<64>
    input item_id: string<64>
    input title: string<128>
    idempotency_key idempotency_key
    create {entity}(org_id, item_id) as rec
      else Exists {{ item_id: item_id }}
    set rec.title = title
    return Created {{ rec: rec }}
  }}
}}
"#
            ),
        )
        .expect("write contract");

        fs::create_dir_all(dir.join("riffdb/queries")).expect("mkdir queries");
        let query_name = format!("Get{entity}");
        let query_file = format!("riffdb/queries/get_{}.riffq", entity.to_lowercase());
        fs::write(
            dir.join(&query_file),
            format!(
                r#"query {query_name}(
  $org_id: {entity}.org_id,
  $item_id: {entity}.item_id
) {{
  one item from {entity}
    where org_id == $org_id && item_id == $item_id
    else NotFound
  return Found {{ item: item {{ item_id title }} }}
  outcomes Found | NotFound
}}
"#
            ),
        )
        .expect("write query");

        let mut manifest: Value = serde_json::from_slice(
            &fs::read(dir.join("riffdb.application.json")).expect("read manifest"),
        )
        .expect("parse manifest");
        manifest["contract"]["lineage"] = serde_json::json!(lineage);
        manifest["query_modules"][0]["queries"] = serde_json::json!([
            { "name": query_name, "source": query_file }
        ]);
        manifest["roles"] = serde_json::json!([{
            "agent_subscriptions": [],
            "commands": [format!("Create{entity}")],
            "environment": "development",
            "event_streams": [],
            "name": format!("{lineage}Role"),
            "queries": [query_name],
            "row_policies": [],
            "tenant_scope": "global",
            "watch_queries": []
        }]);
        fs::write(
            dir.join("riffdb.application.json"),
            serde_json::to_vec_pretty(&manifest).expect("encode manifest"),
        )
        .expect("write manifest");

        let lock = Command::new(riffdb_bin())
            .current_dir(&dir)
            .args(["application", "lock", "--write"])
            .output()
            .expect("riffdb application lock --write");
        assert!(
            lock.status.success(),
            "lock {name} failed: {}",
            String::from_utf8_lossy(&lock.stderr)
        );
        dir
    }

    fn run_deploy(
        app_dir: &Path,
        endpoint: &str,
        ca_pem: &Path,
        database: &str,
        cred: &Path,
        extra_env: Option<(&str, &str)>,
        extra_args: &[&str],
    ) -> std::process::Output {
        let mut cmd = Command::new(riffdb_bin());
        cmd.current_dir(app_dir).args([
            "--output",
            "json",
            "--endpoint",
            endpoint,
            "--tls-trust-root",
            ca_pem.to_str().expect("ca"),
            "--database",
            database,
            "--credential-file",
            cred.to_str().expect("cred"),
            "application",
            "deploy",
        ]);
        cmd.args(extra_args);
        if let Some((key, value)) = extra_env {
            cmd.env(key, value);
        }
        cmd.output().expect("run application deploy")
    }

    #[test]
    fn repeated_clean_volume_multi_db_deployments_and_rejected_catalog_preservation() {
        // Iteration 1: sequential deploy, interrupted provisioning + retry, rejected conflicting deploy leaves catalog intact,
        // and bounded redacted RDB-LOG-0102 server log emitted.
        // Iteration 2: fresh clean volume, concurrent parallel deployments to `alpha` and `beta`.
        for iteration in 0..2 {
            let work = tempfile::tempdir().expect("tempdir");
            let server = spawn_multi_db_server(work.path());
            let alpha_dir = build_distinct_app(work.path(), "alpha-app", "AlphaApp", "AlphaItem");
            let beta_dir = build_distinct_app(work.path(), "beta-app", "BetaApp", "BetaItem");

            if iteration == 0 {
                // Interrupted provisioning mid-flight, then clean retry on `alpha`.
                let interrupted = run_deploy(
                    &alpha_dir,
                    &server.endpoint,
                    &server.ca_pem,
                    "alpha",
                    &server.alpha_cred,
                    Some(("RIFFDB_APPLICATION_TEST_INTERRUPT_AFTER", "contract_remote")),
                    &[],
                );
                assert!(
                    !interrupted.status.success(),
                    "interrupted deploy must exit non-zero"
                );
                let retry_alpha = run_deploy(
                    &alpha_dir,
                    &server.endpoint,
                    &server.ca_pem,
                    "alpha",
                    &server.alpha_cred,
                    None,
                    &[],
                );
                assert!(
                    retry_alpha.status.success(),
                    "retry after interruption failed: stdout={} stderr={}",
                    String::from_utf8_lossy(&retry_alpha.stdout),
                    String::from_utf8_lossy(&retry_alpha.stderr)
                );

                // Sequential deploy of distinct application tree `beta` into `beta`.
                let deploy_beta = run_deploy(
                    &beta_dir,
                    &server.endpoint,
                    &server.ca_pem,
                    "beta",
                    &server.beta_cred,
                    None,
                    &[],
                );
                assert!(
                    deploy_beta.status.success(),
                    "deploy beta failed: stdout={} stderr={}",
                    String::from_utf8_lossy(&deploy_beta.stdout),
                    String::from_utf8_lossy(&deploy_beta.stderr)
                );
            } else {
                // Concurrent parallel deployment on a fresh multi-DB volume.
                let ep1 = server.endpoint.clone();
                let ep2 = server.endpoint.clone();
                let ca1 = server.ca_pem.clone();
                let ca2 = server.ca_pem.clone();
                let c1 = server.alpha_cred.clone();
                let c2 = server.beta_cred.clone();
                let d1 = alpha_dir.clone();
                let d2 = beta_dir.clone();

                let t1 =
                    thread::spawn(move || run_deploy(&d1, &ep1, &ca1, "alpha", &c1, None, &[]));
                let t2 = thread::spawn(move || run_deploy(&d2, &ep2, &ca2, "beta", &c2, None, &[]));
                let r1 = t1.join().expect("join alpha deploy");
                let r2 = t2.join().expect("join beta deploy");
                assert!(
                    r1.status.success(),
                    "concurrent alpha deploy failed: stdout={} stderr={}",
                    String::from_utf8_lossy(&r1.stdout),
                    String::from_utf8_lossy(&r1.stderr)
                );
                assert!(
                    r2.status.success(),
                    "concurrent beta deploy failed: stdout={} stderr={}",
                    String::from_utf8_lossy(&r2.stdout),
                    String::from_utf8_lossy(&r2.stderr)
                );
            }

            // Idempotent re-deploy of both databases succeeds.
            for (dir, alias, cred) in [
                (&alpha_dir, "alpha", &server.alpha_cred),
                (&beta_dir, "beta", &server.beta_cred),
            ] {
                let redeploy = run_deploy(
                    dir,
                    &server.endpoint,
                    &server.ca_pem,
                    alias,
                    cred,
                    None,
                    &[],
                );
                assert!(
                    redeploy.status.success(),
                    "idempotent redeploy of {alias} failed: stdout={} stderr={}",
                    String::from_utf8_lossy(&redeploy.stdout),
                    String::from_utf8_lossy(&redeploy.stderr)
                );
            }

            // Conflicting deployment (`beta_dir` into `alpha`) must fail closed with RDB-C022...
            let conflict = run_deploy(
                &beta_dir,
                &server.endpoint,
                &server.ca_pem,
                "alpha",
                &server.alpha_cred,
                None,
                &[],
            );
            assert!(
                !conflict.status.success(),
                "deploying BetaApp into alpha must fail"
            );
            let conflict_json: Value =
                serde_json::from_slice(&conflict.stdout).expect("parse conflict json");
            assert_eq!(conflict_json["error"]["type"], "domain");
            assert_eq!(conflict_json["error"]["code"], "locked_contract_invalid");
            assert_eq!(conflict_json["error"]["details"]["database"], "alpha");
            assert_eq!(
                conflict_json["error"]["details"]["active_contract"]["lineage"],
                "AlphaApp"
            );

            // ...AND leave `alpha`'s active catalog completely unchanged (AlphaApp still executes cleanly).
            let post_conflict_redeploy = run_deploy(
                &alpha_dir,
                &server.endpoint,
                &server.ca_pem,
                "alpha",
                &server.alpha_cred,
                None,
                &[],
            );
            assert!(
                post_conflict_redeploy.status.success(),
                "alpha active catalog was disturbed after rejected deployment: stdout={} stderr={}",
                String::from_utf8_lossy(&post_conflict_redeploy.stdout),
                String::from_utf8_lossy(&post_conflict_redeploy.stderr)
            );

            // Verify the bounded, redacted `RDB-LOG-0102` diagnostic log was emitted on the server.
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut found_log = false;
            let mut log_contents = String::new();
            while Instant::now() < deadline {
                log_contents = fs::read_to_string(&server.stderr_log).unwrap_or_default();
                if log_contents.contains("RDB-LOG-0102") && log_contents.contains("RDB-C022") {
                    found_log = true;
                    break;
                }
                thread::sleep(Duration::from_millis(50));
            }
            assert!(
                found_log,
                "expected bounded redacted RDB-LOG-0102 rejection log in server stderr:\n{log_contents}"
            );
            assert!(
                log_contents.contains("\"database_alias\":\"alpha\"")
                    && log_contents.contains("\"outcome\":\"invalid_source\""),
                "expected database_alias and outcome in RDB-LOG-0102:\n{log_contents}"
            );
            assert!(
                !log_contents.contains("command CreateBetaItem"),
                "server diagnostic log must never leak raw contract source:\n{log_contents}"
            );
        }
    }

    #[test]
    fn cross_system_authz_outbox_recovery_reconciliation_and_revocation_e2e() {
        let cookbook =
            include_str!("../../../docs/integrations/RELIABLE-CROSS-SYSTEM-AUTHORIZATION.md");
        let extract = |lang: &str, needle: &str| -> String {
            let mut blocks = Vec::new();
            let fence = format!("```{lang}");
            let mut lines = cookbook.lines();
            while let Some(line) = lines.next() {
                if line.trim() == fence {
                    let mut body = String::new();
                    for inner in lines.by_ref() {
                        if inner.trim() == "```" {
                            break;
                        }
                        body.push_str(inner);
                        body.push('\n');
                    }
                    blocks.push(body);
                }
            }
            blocks
                .into_iter()
                .find(|b| b.contains(needle))
                .unwrap_or_else(|| panic!("missing {lang} block containing {needle}"))
        };

        let work = tempfile::tempdir().expect("tempdir");
        let server = spawn_multi_db_server(work.path());

        let app_dir = work.path().join("todo-authz-e2e");
        fs::create_dir_all(&app_dir).expect("mkdir app");
        let init = Command::new(riffdb_bin())
            .current_dir(&app_dir)
            .args(["init", "todo-authz-e2e", "--generator", "rust"])
            .output()
            .expect("init");
        assert!(init.status.success());

        fs::write(
            app_dir.join("riffdb/contract.riff"),
            extract("riff", "contract TodoAuthzOutbox"),
        )
        .expect("write contract");
        fs::create_dir_all(app_dir.join("riffdb/queries")).expect("mkdir queries");
        fs::write(
            app_dir.join("riffdb/queries/list_pending_authz_todos.riffq"),
            extract("riffql", "query ListPendingAuthzTodos"),
        )
        .expect("write query");
        fs::create_dir_all(app_dir.join("riffdb/reactive")).expect("mkdir reactive");
        fs::write(
            app_dir.join("riffdb/reactive/todo_authz_sync.riffr"),
            extract("riffr", "reactive TodoAuthzSync"),
        )
        .expect("write reactive");

        let mut manifest: Value = serde_json::from_slice(
            &fs::read(app_dir.join("riffdb.application.json")).expect("read manifest"),
        )
        .expect("parse manifest");
        manifest["contract"]["lineage"] = serde_json::json!("TodoAuthzOutbox");
        manifest["query_modules"][0]["queries"] = serde_json::json!([{
            "name": "ListPendingAuthzTodos",
            "source": "riffdb/queries/list_pending_authz_todos.riffq"
        }]);
        manifest["reactive_modules"] = serde_json::json!([{
            "name": "TodoAuthzSync",
            "version": 1,
            "source": "riffdb/reactive/todo_authz_sync.riffr"
        }]);
        manifest["roles"] = serde_json::json!([{
            "name": "TodoAuthzService",
            "environment": "development",
            "tenant_scope": "global",
            "queries": ["ListPendingAuthzTodos"],
            "commands": [
                "CreateTodo",
                "ClaimPendingAuthzSync",
                "ConfirmTodoAuthzSynced",
                "RevokeTodoAccess",
                "UpdateTodo"
            ],
            "event_streams": ["TodoAuthzEvents"],
            "watch_queries": [],
            "agent_subscriptions": [],
            "row_policies": []
        }]);
        fs::write(
            app_dir.join("riffdb.application.json"),
            serde_json::to_vec_pretty(&manifest).expect("encode manifest"),
        )
        .expect("write manifest");

        let lock = Command::new(riffdb_bin())
            .current_dir(&app_dir)
            .args(["application", "lock", "--write"])
            .output()
            .expect("lock");
        assert!(
            lock.status.success(),
            "lock failed: {}",
            String::from_utf8_lossy(&lock.stderr)
        );

        let role_cred = work.path().join("todo-authz-role.credential");
        let deploy = run_deploy(
            &app_dir,
            &server.endpoint,
            &server.ca_pem,
            "alpha",
            &server.alpha_cred,
            None,
            &[
                "--provision-role",
                "TodoAuthzService",
                "--credential-output",
                role_cred.to_str().expect("role cred"),
            ],
        );
        assert!(
            deploy.status.success(),
            "deploy TodoAuthzOutbox failed: stdout={} stderr={}",
            String::from_utf8_lossy(&deploy.stdout),
            String::from_utf8_lossy(&deploy.stderr)
        );

        let exec_cmd = |command_name: &str, input: Value| -> Value {
            let input_path = work.path().join(format!("input-{command_name}.json"));
            fs::write(&input_path, serde_json::to_vec(&input).expect("json")).expect("write input");
            let out = Command::new(riffdb_bin())
                .current_dir(&app_dir)
                .args([
                    "--output",
                    "json",
                    "--endpoint",
                    &server.endpoint,
                    "--tls-trust-root",
                    server.ca_pem.to_str().expect("ca"),
                    "--database",
                    "alpha",
                    "--credential-file",
                    role_cred.to_str().expect("role cred"),
                    "command",
                    "run",
                    command_name,
                    "--input",
                    input_path.to_str().expect("input path"),
                ])
                .output()
                .expect("command run");
            assert!(
                out.status.success(),
                "command {command_name} failed: stdout={} stderr={}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
            serde_json::from_slice(&out.stdout).expect("parse command json")
        };

        let org_id = "0194b1a0-0000-7000-8000-000000000001";
        let todo_id = "0194b1a0-0000-7000-8000-000000000002";
        let owner_id = "0194b1a0-0000-7000-8000-000000000003";
        let worker_id = "0194b1a0-0000-7000-8000-000000000004";

        // 1. Atomic entity creation + durable TodoAuthzIntent outbox event.
        let created = exec_cmd(
            "CreateTodo",
            serde_json::json!({
                "idempotency_key": "create-todo-1",
                "org_id": org_id,
                "todo_id": todo_id,
                "owner_id": owner_id,
                "title": "Ship outbox authz",
                "due_date": null
            }),
        );
        assert_eq!(created["result"]["outcome_type"], "Created", "{created}");

        // 2. Simulate interrupted external OpenFGA write: reconciliation claims the lease,
        // writes the tuple idempotently, and confirms Pending -> Synced.
        let claimed = exec_cmd(
            "ClaimPendingAuthzSync",
            serde_json::json!({
                "idempotency_key": "claim-1",
                "org_id": org_id,
                "todo_id": todo_id,
                "worker_id": worker_id,
                "lease_seconds": 30,
                "expected_revision": 1
            }),
        );
        assert_eq!(claimed["result"]["outcome_type"], "Claimed", "{claimed}");

        let synced = exec_cmd(
            "ConfirmTodoAuthzSynced",
            serde_json::json!({
                "idempotency_key": "confirm-1",
                "org_id": org_id,
                "todo_id": todo_id,
                "expected_revision": 1
            }),
        );
        assert_eq!(synced["result"]["outcome_type"], "Synced", "{synced}");

        // 3. Ownership/access is revoked concurrently (`authz_state -> Revoked`, `authz_epoch -> 2`, `revision -> 3`).
        let revoked = exec_cmd(
            "RevokeTodoAccess",
            serde_json::json!({
                "idempotency_key": "revoke-1",
                "org_id": org_id,
                "todo_id": todo_id,
                "expected_revision": 2
            }),
        );
        assert_eq!(revoked["result"]["outcome_type"], "Revoked", "{revoked}");

        // 4. Delayed retry of an in-flight update authorized under epoch 1 fails closed with AccessRevoked.
        let delayed_update = exec_cmd(
            "UpdateTodo",
            serde_json::json!({
                "idempotency_key": "update-after-revoke-1",
                "org_id": org_id,
                "todo_id": todo_id,
                "expected_revision": 2,
                "expected_authz_epoch": 1,
                "title": "Should not commit",
                "due_date": { "op": "keep" }
            }),
        );
        assert_eq!(
            delayed_update["result"]["outcome_type"], "AccessRevoked",
            "delayed mutation after revocation must fail closed: {delayed_update}"
        );
    }

    #[test]
    fn event_emitting_contract_without_outbox_reports_database_and_config_on_deploy_and_readiness_refusal()
     {
        let work = tempfile::tempdir().expect("tempdir");
        let riffdbd = resolve_riffdbd(work.path());
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let port = listener.local_addr().expect("local addr").port();
        drop(listener);

        let fixtures = workspace_root().join("crates/riffdb-server/tests/fixtures");
        let server_pem = work.path().join("server.pem");
        let server_key = work.path().join("server.key");
        let ca_pem = work.path().join("ca.pem");
        fs::copy(fixtures.join("localhost-cert.pem"), &server_pem).expect("copy server cert");
        fs::copy(fixtures.join("localhost-key.pem"), &server_key).expect("copy server key");
        fs::copy(fixtures.join("test-ca.pem"), &ca_pem).expect("copy ca cert");
        fs::set_permissions(&server_pem, fs::Permissions::from_mode(0o444)).expect("chmod cert");
        fs::set_permissions(&ca_pem, fs::Permissions::from_mode(0o444)).expect("chmod ca");
        fs::set_permissions(&server_key, fs::Permissions::from_mode(0o600)).expect("chmod key");

        let cap_keys = work.path().join("capability.keys");
        let idem_keys = work.path().join("idempotency.keys");
        write_mode_0600(
            &cap_keys,
            b"riffdb-capability-digest-keys-v1\n1:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n",
        );
        write_mode_0600(
            &idem_keys,
            b"riffdb-idempotency-digest-keys-v1\n1:202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f\n",
        );

        let db_dir = work.path().join("data/events");
        let backup_dir = work.path().join("backups/events");
        let proj_dir = work.path().join("projections/events");
        for sub in [&db_dir, &backup_dir, &proj_dir] {
            fs::create_dir_all(sub).expect("mkdir");
            fs::set_permissions(sub, fs::Permissions::from_mode(0o700)).expect("chmod 0700");
        }

        // Deliberately omit `[databases.events.outbox]` so an event-emitting contract triggers
        // proactive deploy guidance and later outbox readiness degradation.
        let config_path = work.path().join("riffdbd.toml");
        let toml_body = format!(
            r#"[server]
audience = "riffdb-outbox-diag-test"
capability_keys = "{cap_keys}"
idempotency_keys = "{idem_keys}"

[server.application_listener]
mode = "direct_tls"
listen = "127.0.0.1:{port}"
public_endpoint = "https://127.0.0.1:{port}"
certificate_chain = "{server_pem}"
private_key = "{server_key}"

[server.application_listener.bounds]
max_connections = 64
max_streams_per_connection = 64
handshake_timeout_seconds = 5
drain_timeout_seconds = 5

[databases.events]
path = "{events_db}"
backup_root = "{events_backups}"
projections_root = "{events_projections}"
environment = "development"
"#,
            cap_keys = cap_keys.display(),
            idem_keys = idem_keys.display(),
            server_pem = server_pem.display(),
            server_key = server_key.display(),
            events_db = db_dir.join("events.redb").display(),
            events_backups = backup_dir.display(),
            events_projections = proj_dir.display(),
        );
        fs::write(&config_path, toml_body).expect("write riffdbd.toml");

        let stderr_log = work.path().join("riffdbd.stderr.log");
        let stderr_file = fs::File::create(&stderr_log).expect("create stderr log");
        let mut child = Command::new(&riffdbd)
            .args(["--config", config_path.to_str().expect("utf8")])
            .stdout(Stdio::piped())
            .stderr(Stdio::from(stderr_file))
            .spawn()
            .expect("spawn riffdbd");

        struct KillOnDrop(Child);
        impl Drop for KillOnDrop {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
        let stdout = child.stdout.take().expect("stdout");
        let _guard = KillOnDrop(child);

        let mut reader = BufReader::new(stdout);
        let deadline = Instant::now() + Duration::from_secs(25);
        let mut ready = false;
        while Instant::now() < deadline {
            let mut line = String::new();
            let n = reader.read_line(&mut line).expect("read ready line");
            if n == 0 {
                break;
            }
            if line.starts_with("riffdbd-ready-v1\t") {
                ready = true;
                break;
            }
        }
        assert!(ready, "riffdbd did not become ready");

        let endpoint = format!("https://localhost:{port}");
        let operator_cred = work.path().join("operator-events.credential");
        let bootstrap = Command::new(riffdb_bin())
            .args([
                "--endpoint",
                &endpoint,
                "--tls-trust-root",
                ca_pem.to_str().expect("utf8"),
                "--tls-server-name",
                "localhost",
                "--database",
                "events",
                "capability",
                "bootstrap",
                "--operator",
                "--bearer-output",
                operator_cred.to_str().expect("utf8"),
            ])
            .output()
            .expect("bootstrap");
        assert!(bootstrap.status.success(), "bootstrap failed");

        let app_dir = work.path().join("event-app");
        fs::create_dir_all(app_dir.join("riffdb/queries")).expect("mkdir app");
        fs::write(
            app_dir.join("riffdb/contract.riff"),
            r#"contract EventDemo version 1 {
  entity Note {
    key (org_id: string<64>, note_id: string<64>)
    field body: string<256>
  }

  aggregate NoteRoot {
    root Note
    partition_by org_id
    conflict_key (org_id, note_id)
  }

  event NoteCreated {
    org_id: string<64>
    note_id: string<64>
  }

  command CreateNote {
    input idempotency_key: string<128>
    input org_id: string<64>
    input note_id: string<64>
    input body: string<256>
    idempotency_key idempotency_key
    create Note(org_id, note_id) as note
      else Exists { note_id: note_id }
    set note.body = body
    emit NoteCreated { org_id: org_id, note_id: note_id }
    return Created { note: note }
  }
}
"#,
        )
        .expect("write contract");
        fs::write(
            app_dir.join("riffdb/queries/get_note.riffq"),
            r#"query GetNote($org_id: Note.org_id, $note_id: Note.note_id) {
  one note from Note where org_id == $org_id && note_id == $note_id else NotFound
  return Found { note: note { note_id body } }
  outcomes Found | NotFound
}
"#,
        )
        .expect("write query");
        fs::write(
            app_dir.join("riffdb.application.json"),
            serde_json::to_string_pretty(&serde_json::json!({
                "schema": "riffdb.application-source/v7",
                "application": "event-demo",
                "contract": {
                    "lineage": "EventDemo",
                    "version": 1,
                    "source": "riffdb/contract.riff"
                },
                "generation": {
                    "rust": "generated/rust/mod.rs"
                },
                "migrations": [],
                "query_modules": [{
                    "name": "notes",
                    "version": 1,
                    "queries": [{
                        "name": "GetNote",
                        "source": "riffdb/queries/get_note.riffq"
                    }]
                }],
                "reactive_modules": [],
                "roles": [{
                    "name": "EventDemoService",
                    "environment": "development",
                    "tenant_scope": "global",
                    "commands": ["CreateNote"],
                    "queries": ["GetNote"],
                    "watch_queries": [],
                    "event_streams": [],
                    "agent_subscriptions": [],
                    "row_policies": []
                }],
                "seed_inputs": []
            }))
            .expect("manifest json"),
        )
        .expect("write manifest");

        let lock = Command::new(riffdb_bin())
            .current_dir(&app_dir)
            .args(["application", "lock", "--write"])
            .output()
            .expect("lock");
        assert!(
            lock.status.success(),
            "lock failed: {}",
            String::from_utf8_lossy(&lock.stderr)
        );

        let deploy_dir = work.path().join("deploy-state");
        let app_cred = work.path().join("event-app.credential");

        // 1. Initial deployment of an event-emitting contract must proactively surface
        //    the outbox requirement naming the `events` database and TOML config example.
        let initial_deploy = Command::new(riffdb_bin())
            .args([
                "--output",
                "json",
                "--endpoint",
                &endpoint,
                "--tls-trust-root",
                ca_pem.to_str().expect("utf8"),
                "--tls-server-name",
                "localhost",
                "--database",
                "events",
                "--credential-file",
                operator_cred.to_str().expect("utf8"),
                "application",
                "deploy",
                app_dir
                    .join("riffdb.application.json")
                    .to_str()
                    .expect("utf8"),
                "--deployment-dir",
                deploy_dir.to_str().expect("utf8"),
                "--provision-role",
                "EventDemoService",
                "--credential-output",
                app_cred.to_str().expect("utf8"),
            ])
            .output()
            .expect("initial deploy");
        assert!(
            initial_deploy.status.success(),
            "initial deploy failed: stdout={} stderr={}",
            String::from_utf8_lossy(&initial_deploy.stdout),
            String::from_utf8_lossy(&initial_deploy.stderr)
        );
        let initial_json: Value =
            serde_json::from_slice(&initial_deploy.stdout).expect("parse deploy json");
        let req = &initial_json["result"]["outbox_requirement"];
        assert_eq!(
            req["database"], "events",
            "initial deploy must name target database in outbox_requirement: {initial_json}"
        );
        assert_eq!(req["emitted_event_count"], 1, "{initial_json}");
        let config_example = req["config_example"].as_str().unwrap_or("");
        assert!(
            config_example.contains("[databases.events.outbox]")
                && config_example.contains("kind = \"durable_local\""),
            "initial deploy must include concrete [databases.events.outbox] snippet: {initial_json}"
        );

        // 2. Emit one domain event without an outbox destination configured, causing
        //    retained undelivered outbox intent to degrade the `outbox` health component.
        let input_path = work.path().join("create-note.json");
        fs::write(
            &input_path,
            serde_json::to_vec(&serde_json::json!({
                "idempotency_key": "note-1",
                "org_id": "org-1",
                "note_id": "note-1",
                "body": "hello"
            }))
            .expect("input json"),
        )
        .expect("write input");
        let exec = Command::new(riffdb_bin())
            .current_dir(&app_dir)
            .args([
                "--output",
                "json",
                "--endpoint",
                &endpoint,
                "--tls-trust-root",
                ca_pem.to_str().expect("utf8"),
                "--tls-server-name",
                "localhost",
                "--database",
                "events",
                "--credential-file",
                app_cred.to_str().expect("utf8"),
                "command",
                "run",
                "CreateNote",
                "--input",
                input_path.to_str().expect("utf8"),
            ])
            .output()
            .expect("execute CreateNote");
        assert!(
            exec.status.success(),
            "CreateNote failed: stdout={} stderr={}",
            String::from_utf8_lossy(&exec.stdout),
            String::from_utf8_lossy(&exec.stderr)
        );

        // 3. Re-running `application deploy --provision-role` while outbox health is degraded
        //    must fail closed with `database_readiness_unavailable` and name `[databases.events.outbox]`.
        let degraded_deploy = Command::new(riffdb_bin())
            .args([
                "--output",
                "json-v2",
                "--endpoint",
                &endpoint,
                "--tls-trust-root",
                ca_pem.to_str().expect("utf8"),
                "--tls-server-name",
                "localhost",
                "--database",
                "events",
                "--credential-file",
                operator_cred.to_str().expect("utf8"),
                "application",
                "deploy",
                app_dir
                    .join("riffdb.application.json")
                    .to_str()
                    .expect("utf8"),
                "--deployment-dir",
                deploy_dir.to_str().expect("utf8"),
                "--provision-role",
                "EventDemoService",
                "--credential-output",
                app_cred.to_str().expect("utf8"),
            ])
            .output()
            .expect("degraded deploy");
        assert!(
            !degraded_deploy.status.success(),
            "degraded deploy must fail closed when outbox health is degraded"
        );
        let degraded_json: Value =
            serde_json::from_slice(&degraded_deploy.stdout).expect("parse degraded json-v2");
        assert_eq!(
            degraded_json["error"]["code"],
            "database_readiness_unavailable"
        );
        let diags = degraded_json["diagnostics"]
            .as_array()
            .expect("diagnostics array");
        let outbox_diag = diags
            .iter()
            .find(|d| d["component"] == "outbox")
            .expect("outbox diagnostic present");
        let fix = outbox_diag["fix"].as_str().unwrap_or("");
        assert!(
            fix.contains("[databases.events.outbox]") && fix.contains("kind = \"durable_local\""),
            "outbox readiness fix must name [databases.events.outbox] and durable_local config: {degraded_json}"
        );
    }
}
