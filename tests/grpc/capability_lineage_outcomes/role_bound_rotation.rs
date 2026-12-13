//! ADR-0431: role-bound and deployment credential replacements rotate within
//! their capability lineage. Every proof runs through a real `riffdbd` under
//! production durability and drives the public `riffdb` CLI.

use super::*;

const APPLICATION_ROLE: &str = "TicketDeskApplication";
const APPLICATION_PRINCIPAL: &str = "service:app";
const SEEDER_ROLE: &str = "TicketDeskSeeder";
const DEPLOYMENT_PRINCIPAL: &str = "app:ticketdesk-reactive";
const FACT_ROLE: &str = "LabelWriter";
const FACT_POLICY: &str = "\n  principal fact org_ids: list<uuid, 8>\n\n  \
    row policy LabelAccess on Label {\n    \
    allow read when organization_id in principal.fact.org_ids\n    \
    allow create when organization_id in principal.fact.org_ids\n  }\n";

fn path_text(path: &Path) -> TestResult<&str> {
    path.to_str().ok_or_else(|| test_err("non-UTF-8 test path"))
}

fn operator_cli(harness: &Harness, cwd: &Path, args: &[&str]) -> TestResult<(i32, Value, String)> {
    let config = path_text(&harness.operator_config_path)?;
    harness.run_cli(cwd, &[&["--config", config][..], args].concat())
}

/// Binds `role` for `principal` through `riffdb role bind`, adding `extra`.
fn role_bind(
    harness: &Harness,
    app_dir: &Path,
    role: &str,
    principal: &str,
    credential: &Path,
    extra: &[&str],
) -> TestResult<(i32, Value, String)> {
    operator_cli(
        harness,
        app_dir,
        &[
            &[
                "role",
                "bind",
                "riffdb.application.json",
                "--role",
                role,
                "--principal",
                principal,
                "--actor-kind",
                "service",
                "--lifetime-seconds",
                "3600",
                "--audience",
                AUDIENCE,
                "--credential-output",
                path_text(credential)?,
            ][..],
            extra,
        ]
        .concat(),
    )
}

fn bound_capability_id(bind: &Value) -> TestResult<String> {
    bind["result"]["transition"]["identity"]["capability_id"]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| test_err(format!("role bind reported no capability: {bind}")))
}

fn copy_ticketdesk(harness: &Harness, name: &str) -> TestResult<PathBuf> {
    let app_dir = harness.root.join(name);
    copy_tree(&workspace_root().join("examples/ticketdesk"), &app_dir)?;
    Ok(app_dir)
}

fn deploy(harness: &Harness, app_dir: &Path, extra: &[&str]) -> TestResult<(i32, Value, String)> {
    operator_cli(
        harness,
        app_dir,
        &[
            &[
                "application",
                "deploy",
                "riffdb.application.json",
                "--lock",
                "riffdb.application.lock.json",
            ][..],
            extra,
        ]
        .concat(),
    )
}

/// The CLI's exit status when a deployment test crash arm fires.
const INTERRUPTED_EXIT: i32 = 86;

/// Runs a deployment that stops at the named crash arm, returning its status.
fn deploy_interrupted_after(
    harness: &Harness,
    app_dir: &Path,
    extra: &[&str],
    stage: &str,
) -> TestResult<i32> {
    let config = path_text(&harness.operator_config_path)?;
    let output = Command::new(&harness.bins.riffdb)
        .current_dir(app_dir)
        .env("RIFFDB_APPLICATION_TEST_INTERRUPT_AFTER", stage)
        .args([
            "--config",
            config,
            "application",
            "deploy",
            "riffdb.application.json",
        ])
        .args(["--lock", "riffdb.application.lock.json"])
        .args(extra)
        .output()?;
    Ok(output.status.code().unwrap_or(-1))
}

/// Seeds one organization, user and project, returning their identifiers.
async fn seed_cell(
    harness: &Harness,
    app_dir: &Path,
    seed: u32,
) -> TestResult<(String, String, String)> {
    let seeder_credential = harness.root.join(format!("seeder-{seed}.credential"));
    let (code, bind, stderr) = role_bind(
        harness,
        app_dir,
        SEEDER_ROLE,
        "service:seeder",
        &seeder_credential,
        &[],
    )?;
    assert_eq!(code, 0, "bind seeder failed: {bind} {stderr}");
    let mut seeder = TicketDeskClient::new(
        harness.connect_stable().await?,
        harness.metadata_from_file(&seeder_credential)?,
        AttemptBudget::new(1).expect("budget"),
    );
    let organization = uuid_string(11_000 + seed);
    let user = uuid_string(12_000 + seed);
    let project = uuid_string(13_000 + seed);
    seeder
        .create_organization(CreateOrganizationInput {
            idempotency_key: format!("rotation-org-{seed}"),
            organization_id: organization.clone(),
            name: format!("Rotation {seed}"),
        })
        .await?;
    seeder
        .create_user(CreateUserInput {
            idempotency_key: format!("rotation-user-{seed}"),
            organization_id: organization.clone(),
            user_id: user.clone(),
            email: format!("rotation{seed}@example.com"),
            display_name: "Rotation".to_owned(),
        })
        .await?;
    seeder
        .create_project(CreateProjectInput {
            idempotency_key: format!("rotation-project-{seed}"),
            organization_id: organization.clone(),
            project_id: project.clone(),
            name: "Rotation".to_owned(),
        })
        .await?;
    Ok((organization, user, project))
}

fn ticket_input(key: &str, cell: &(String, String, String), ticket: u32) -> CreateTicketInput {
    let (organization, user, project) = cell;
    CreateTicketInput {
        idempotency_key: key.to_owned(),
        organization_id: organization.clone(),
        ticket_id: uuid_string(14_000 + ticket),
        project_id: project.clone(),
        reporter_id: user.clone(),
        assignee_id: user.clone(),
        title: format!("Rotation ticket {ticket}"),
        status: riffdb_ticketdesk::TicketStatus::Open,
    }
}

async fn application_client(harness: &Harness, credential: &Path) -> TestResult<TicketDeskClient> {
    Ok(TicketDeskClient::new(
        harness.connect_stable().await?,
        harness.metadata_from_file(credential)?,
        AttemptBudget::new(1).expect("budget"),
    ))
}

fn assert_key_held_by_another_lineage(error: &impl std::fmt::Debug, label: &str) {
    let debug = format!("{error:?}");
    assert!(
        debug.contains("IdempotencyKeyReuse") && debug.contains("KeyHeldByAnotherCapability"),
        "{label}: expected IdempotencyKeyReuse with KeyHeldByAnotherCapability, got {debug}"
    );
}

/// The capability the deployment state currently retains for its role, with a
/// private copy of its credential under the test root.
fn deployed_role_credential(
    harness: &Harness,
    deployments: &Path,
) -> TestResult<(String, PathBuf)> {
    let state_path = deployments.join("default/deployment-state.json");
    let state: Value = serde_json::from_slice(&fs::read(&state_path)?)?;
    let role = &state["role"];
    let capability = role["capability_id"]
        .as_str()
        .ok_or_else(|| test_err(format!("deployment state has no role capability: {state}")))?;
    // An empty file name is the deployment's legacy `application.credential`.
    let file = match role["credential_file"].as_str() {
        None | Some("") => "application.credential",
        Some(file) => file,
    };
    let copy = harness
        .root
        .join(format!("deployed-{capability}.credential"));
    write_mode(
        &copy,
        &fs::read(deployments.join("default").join(file))?,
        0o600,
    )?;
    Ok((capability.to_owned(), copy))
}

/// OBL-0431-1: a `role bind --rotates` successor of a role-bound predecessor
/// replays the predecessor's complete outcome after `role revoke --reason
/// replaced`, while a plain re-bind of the same principal gets key reuse.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
// req: RAP-007, DRV-001
async fn a_role_bound_rotation_recovers_its_predecessors_outcome() -> TestResult<()> {
    let harness = Harness::new("obl-0431-1")?;
    let mut daemon = harness.start_daemon()?;
    let _bootstrap_id = harness.bootstrap_operator()?;
    let app_dir = copy_ticketdesk(&harness, "ticketdesk")?;
    let (code, deployed, stderr) = deploy(&harness, &app_dir, &[])?;
    assert_eq!(code, 0, "TicketDesk deploy failed: {deployed} {stderr}");
    let cell = seed_cell(&harness, &app_dir, 1).await?;

    let predecessor_credential = harness.root.join("predecessor.credential");
    let (code, bind, stderr) = role_bind(
        &harness,
        &app_dir,
        APPLICATION_ROLE,
        APPLICATION_PRINCIPAL,
        &predecessor_credential,
        &[],
    )?;
    assert_eq!(code, 0, "bind predecessor failed: {bind} {stderr}");
    let predecessor = bound_capability_id(&bind)?;
    let mut predecessor_client = application_client(&harness, &predecessor_credential).await?;
    let committed = predecessor_client
        .create_ticket(ticket_input("rotation-ticket-1", &cell, 1))
        .await?;
    assert!(!committed.replayed);
    let committed_sequence = committed
        .commit_sequence
        .ok_or("the predecessor's command has no commit sequence")?;

    let successor_credential = harness.root.join("successor.credential");
    let (code, rotated, stderr) = role_bind(
        &harness,
        &app_dir,
        APPLICATION_ROLE,
        APPLICATION_PRINCIPAL,
        &successor_credential,
        &["--rotates", &predecessor],
    )?;
    assert_eq!(code, 0, "role bind --rotates failed: {rotated} {stderr}");
    assert_ne!(bound_capability_id(&rotated)?, predecessor);
    let (code, revoked, stderr) = operator_cli(
        &harness,
        &app_dir,
        &["role", "revoke", &predecessor, "--reason", "replaced"],
    )?;
    assert_eq!(
        code, 0,
        "revoking the predecessor failed: {revoked} {stderr}"
    );
    predecessor_client
        .create_ticket(ticket_input("rotation-ticket-1", &cell, 1))
        .await
        .expect_err("the revoked predecessor must be refused");

    let mut successor_client = application_client(&harness, &successor_credential).await?;
    let replay = successor_client
        .create_ticket(ticket_input("rotation-ticket-1", &cell, 1))
        .await?;
    assert!(
        replay.replayed,
        "the rotated successor must replay the predecessor's outcome"
    );
    assert_eq!(replay.commit_sequence, Some(committed_sequence));

    let sibling_credential = harness.root.join("sibling.credential");
    let (code, sibling, stderr) = role_bind(
        &harness,
        &app_dir,
        APPLICATION_ROLE,
        APPLICATION_PRINCIPAL,
        &sibling_credential,
        &[],
    )?;
    assert_eq!(code, 0, "plain re-bind failed: {sibling} {stderr}");
    let refused = application_client(&harness, &sibling_credential)
        .await?
        .create_ticket(ticket_input("rotation-ticket-1", &cell, 1))
        .await
        .expect_err("a plain re-bind must not replay the predecessor's outcome");
    assert_key_held_by_another_lineage(&refused, "plain re-bind");

    daemon.shutdown()?;
    Ok(())
}

/// OBL-0431-2: `role bind --rotates` naming a predecessor of another role,
/// other principal facts or another principal is refused, writes no credential
/// and creates no capability; the predecessor keeps no successor.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
// req: RAP-007
async fn a_role_bound_rotation_with_an_unequal_grant_is_refused() -> TestResult<()> {
    let harness = Harness::new("obl-0431-2")?;
    let mut daemon = harness.start_daemon()?;
    let _bootstrap_id = harness.bootstrap_operator()?;
    let app_dir = copy_ticketdesk(&harness, "ticketdesk-facts")?;
    add_fact_role(&harness, &app_dir)?;
    let (code, deployed, stderr) = deploy(&harness, &app_dir, &[])?;
    assert_eq!(
        code, 0,
        "TicketDesk fact variant deploy failed: {deployed} {stderr}"
    );

    let facts_a = harness.root.join("facts-a.json");
    let facts_b = harness.root.join("facts-b.json");
    write_mode(
        &facts_a,
        format!(r#"{{"org_ids":[{{"$uuid":"{}"}}]}}"#, uuid_string(15_001)).as_bytes(),
        0o600,
    )?;
    write_mode(
        &facts_b,
        format!(r#"{{"org_ids":[{{"$uuid":"{}"}}]}}"#, uuid_string(15_002)).as_bytes(),
        0o600,
    )?;

    let application = harness.root.join("application.credential");
    let (code, bind, stderr) = role_bind(
        &harness,
        &app_dir,
        SEEDER_ROLE,
        APPLICATION_PRINCIPAL,
        &application,
        &[],
    )?;
    assert_eq!(code, 0, "bind seeder predecessor failed: {bind} {stderr}");
    let application_id = bound_capability_id(&bind)?;
    let labels = harness.root.join("labels.credential");
    let (code, bind, stderr) = role_bind(
        &harness,
        &app_dir,
        FACT_ROLE,
        "service:labels",
        &labels,
        &["--principal-facts", path_text(&facts_a)?],
    )?;
    assert_eq!(code, 0, "bind fact predecessor failed: {bind} {stderr}");
    let labels_id = bound_capability_id(&bind)?;

    let refusals: [(&str, &str, &str, Vec<&str>); 3] = [
        (
            "another role",
            FACT_ROLE,
            APPLICATION_PRINCIPAL,
            vec![
                "--rotates",
                &application_id,
                "--principal-facts",
                path_text(&facts_a)?,
            ],
        ),
        (
            "another principal",
            SEEDER_ROLE,
            "service:other",
            vec!["--rotates", &application_id],
        ),
        (
            "other principal facts",
            FACT_ROLE,
            "service:labels",
            vec![
                "--rotates",
                &labels_id,
                "--principal-facts",
                path_text(&facts_b)?,
            ],
        ),
    ];
    for (index, (label, role, principal, extra)) in refusals.iter().enumerate() {
        let credential = harness.root.join(format!("refused-{index}.credential"));
        let (code, refused, stderr) =
            role_bind(&harness, &app_dir, role, principal, &credential, extra)?;
        assert_ne!(code, 0, "{label}: rotation succeeded: {refused} {stderr}");
        assert_eq!(refused["ok"], false, "{label}: {refused}");
        assert_eq!(refused["command"], "role.bind", "{label}: {refused}");
        assert_eq!(
            refused["error"]["type"], "public",
            "{label}: the server must refuse the rotation: {refused}"
        );
        assert_eq!(
            refused["error"]["code"], "validation_failed",
            "{label}: {refused}"
        );
        assert!(
            !credential.exists(),
            "{label}: a refused rotation wrote a credential"
        );
    }

    // A malformed value, or one naming the new capability itself, is refused
    // locally before any request.
    let own_id = uuid_string(16_001);
    for (label, extra) in [
        ("malformed", vec!["--rotates", "not-a-uuid"]),
        (
            "self",
            vec![
                "--rotates",
                own_id.as_str(),
                "--capability-id",
                own_id.as_str(),
            ],
        ),
    ] {
        let credential = harness.root.join(format!("local-{label}.credential"));
        let (code, refused, stderr) = role_bind(
            &harness,
            &app_dir,
            SEEDER_ROLE,
            APPLICATION_PRINCIPAL,
            &credential,
            &extra,
        )?;
        assert_ne!(code, 0, "{label}: {refused} {stderr}");
        assert_eq!(refused["error"]["type"], "local", "{label}: {refused}");
        assert_eq!(
            refused["error"]["code"], "input_invalid",
            "{label}: {refused}"
        );
        assert!(!credential.exists(), "{label}: wrote a credential");
    }

    // Neither predecessor gained a successor: an equal-grant rotation of each
    // still succeeds, and each is refused a second successor.
    for (label, role, principal, predecessor, facts) in [
        (
            "seeder",
            SEEDER_ROLE,
            APPLICATION_PRINCIPAL,
            &application_id,
            None,
        ),
        (
            "labels",
            FACT_ROLE,
            "service:labels",
            &labels_id,
            Some(&facts_a),
        ),
    ] {
        let mut extra = vec!["--rotates", predecessor.as_str()];
        if let Some(facts) = facts {
            extra.extend(["--principal-facts", path_text(facts)?]);
        }
        let credential = harness.root.join(format!("successor-{label}.credential"));
        let (code, rotated, stderr) =
            role_bind(&harness, &app_dir, role, principal, &credential, &extra)?;
        assert_eq!(
            code, 0,
            "{label}: equal-grant rotation failed: {rotated} {stderr}"
        );
        let second = harness.root.join(format!("second-{label}.credential"));
        let (code, refused, stderr) =
            role_bind(&harness, &app_dir, role, principal, &second, &extra)?;
        assert_ne!(
            code, 0,
            "{label}: a second successor was accepted: {refused} {stderr}"
        );
        assert_eq!(
            refused["error"]["code"], "validation_failed",
            "{label}: {refused}"
        );
    }

    daemon.shutdown()?;
    // Operator, two predecessors and their two successors: no refused request
    // created a capability.
    let (code, listed, stderr) = harness.run_cli(
        &harness.root,
        &[
            "--output",
            "json",
            "capability",
            "list",
            "--database-path",
            path_text(&harness.database_path)?,
        ],
    )?;
    assert_eq!(code, 0, "capability list failed: {listed} {stderr}");
    let capabilities = listed["result"]["capabilities"]
        .as_array()
        .ok_or_else(|| test_err(format!("capability list has no capabilities: {listed}")))?;
    assert_eq!(
        capabilities.len(),
        5,
        "a refused rotation created a capability: {listed}"
    );
    Ok(())
}

/// OBL-0431-4: a deployment's credential replacement keeps the lineage of an
/// unchanged role, starts a new one after a role change, and fails without
/// fallback when the server refuses the rotation. The provisioned role is the
/// seeder, whose commands emit no event, so deployment readiness never waits on
/// an outbox destination this harness does not configure.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
// req: RAP-007, DRV-001
async fn a_deployment_credential_replacement_keeps_the_lineage_of_an_unchanged_role()
-> TestResult<()> {
    let harness = Harness::new("obl-0431-4")?;
    let mut daemon = harness.start_daemon()?;
    let _bootstrap_id = harness.bootstrap_operator()?;
    let app_dir = copy_ticketdesk(&harness, "ticketdesk-deploy")?;
    let deployments = harness.root.join("deployments");
    fs::create_dir_all(&deployments)?;
    fs::set_permissions(&deployments, fs::Permissions::from_mode(0o700))?;
    let deployment_dir = path_text(&deployments)?.to_owned();
    let provision = [
        "--provision-role",
        SEEDER_ROLE,
        "--deployment-dir",
        &deployment_dir,
    ];
    let replace = [&provision[..], &["--replace-role-credential"][..]].concat();
    let organization = |key: &str, seed: u32| CreateOrganizationInput {
        idempotency_key: key.to_owned(),
        organization_id: uuid_string(17_000 + seed),
        name: format!("Deployment {seed}"),
    };

    let (code, deployed, stderr) = deploy(&harness, &app_dir, &provision)?;
    assert_eq!(code, 0, "provisioning deploy failed: {deployed} {stderr}");
    let (first_id, first_credential) = deployed_role_credential(&harness, &deployments)?;
    let committed = application_client(&harness, &first_credential)
        .await?
        .create_organization(organization("deploy-org-1", 1))
        .await?;
    assert!(!committed.replayed);
    let committed_sequence = committed
        .commit_sequence
        .ok_or("the provisioned credential's command has no commit sequence")?;

    // 1. An unchanged role: the replacement joins the predecessor's lineage.
    let (code, replaced, stderr) = deploy(&harness, &app_dir, &replace)?;
    assert_eq!(
        code, 0,
        "unchanged-role replacement failed: {replaced} {stderr}"
    );
    let (second_id, second_credential) = deployed_role_credential(&harness, &deployments)?;
    assert_ne!(second_id, first_id);
    let replay = application_client(&harness, &second_credential)
        .await?
        .create_organization(organization("deploy-org-1", 1))
        .await?;
    assert!(replay.replayed, "an unchanged-role replacement must replay");
    assert_eq!(replay.commit_sequence, Some(committed_sequence));

    // 1a. A lost successor secret (Amendment 1): the replacement is stopped
    // after the server created the successor and before its credential was
    // retained. The next run revokes that successor and surfaces the loss;
    // the retry rotates the revoked successor and keeps the lineage.
    let interrupted = deploy_interrupted_after(
        &harness,
        &app_dir,
        &replace,
        "rotation_successor_created_remote",
    )?;
    assert_eq!(
        interrupted, INTERRUPTED_EXIT,
        "the replacement did not stop at its crash arm"
    );
    let (code, surfaced, stderr) = deploy(&harness, &app_dir, &replace)?;
    assert_ne!(
        code, 0,
        "a lost successor secret was not surfaced: {surfaced} {stderr}"
    );
    assert_eq!(
        surfaced["error"]["code"], "rotation_successor_secret_unavailable",
        "{surfaced}"
    );
    let (code, retried, stderr) = deploy(&harness, &app_dir, &replace)?;
    assert_eq!(
        code, 0,
        "the retry after a lost secret failed: {retried} {stderr}"
    );
    let (retried_id, retried_credential) = deployed_role_credential(&harness, &deployments)?;
    assert_ne!(retried_id, second_id);
    let replay = application_client(&harness, &retried_credential)
        .await?
        .create_organization(organization("deploy-org-1", 1))
        .await?;
    assert!(replay.replayed, "the retry after a lost secret must replay");
    assert_eq!(replay.commit_sequence, Some(committed_sequence));
    let second_id = retried_id;
    let second_credential = retried_credential;

    // 2. A refused rotation: the retained predecessor already has a successor.
    let taken = harness.root.join("taken-successor.credential");
    let (code, taken_bind, stderr) = role_bind(
        &harness,
        &app_dir,
        SEEDER_ROLE,
        DEPLOYMENT_PRINCIPAL,
        &taken,
        &["--rotates", &second_id],
    )?;
    assert_eq!(
        code, 0,
        "taking the successor slot failed: {taken_bind} {stderr}"
    );
    let state_path = deployments.join("default/deployment-state.json");
    let state_before = fs::read(&state_path)?;
    let (code, refused, stderr) = deploy(&harness, &app_dir, &replace)?;
    assert_ne!(
        code, 0,
        "a refused rotation must fail the deployment: {refused} {stderr}"
    );
    assert_eq!(refused["ok"], false, "{refused}");
    assert_eq!(refused["error"]["code"], "validation_failed", "{refused}");
    assert_eq!(
        fs::read(&state_path)?,
        state_before,
        "a refused rotation changed the retained deployment state"
    );
    let still_active = application_client(&harness, &second_credential)
        .await?
        .create_organization(organization("deploy-org-2", 2))
        .await?;
    assert!(!still_active.replayed, "the predecessor must stay active");

    // 3. A changed role: the replacement starts a new lineage.
    change_seeder_role(&harness, &app_dir)?;
    let (code, changed, stderr) = deploy(&harness, &app_dir, &replace)?;
    assert_eq!(
        code, 0,
        "changed-role replacement failed: {changed} {stderr}"
    );
    let (third_id, third_credential) = deployed_role_credential(&harness, &deployments)?;
    assert_ne!(third_id, second_id);
    let refused = application_client(&harness, &third_credential)
        .await?
        .create_organization(organization("deploy-org-1", 1))
        .await
        .expect_err("a changed-role replacement must not replay");
    assert_key_held_by_another_lineage(&refused, "changed-role replacement");

    daemon.shutdown()?;
    Ok(())
}

fn relock(harness: &Harness, app_dir: &Path) -> TestResult<()> {
    let (code, locked, stderr) = harness.run_cli(app_dir, &["application", "lock", "--write"])?;
    if code != 0 {
        return Err(test_err(format!(
            "application lock failed: {locked} {stderr}"
        )));
    }
    Ok(())
}

fn edit_manifest(app_dir: &Path, edit: impl FnOnce(&mut Value)) -> TestResult<()> {
    let path = app_dir.join("riffdb.application.json");
    let mut manifest: Value = serde_json::from_slice(&fs::read(&path)?)?;
    edit(&mut manifest);
    fs::write(&path, serde_json::to_vec_pretty(&manifest)?)?;
    Ok(())
}

/// Adds the fact-declaring `LabelWriter` role and its row policy, keeping only
/// the seeder beside it.
fn add_fact_role(harness: &Harness, app_dir: &Path) -> TestResult<()> {
    let contract_path = app_dir.join("riffdb/contract.riff");
    let contract = fs::read_to_string(&contract_path)?;
    let body = contract
        .trim_end()
        .strip_suffix('}')
        .ok_or_else(|| test_err("the TicketDesk contract no longer ends its block"))?;
    fs::write(&contract_path, format!("{body}{FACT_POLICY}}}\n"))?;
    edit_manifest(app_dir, |manifest| {
        manifest["schema"] = serde_json::json!("riffdb.application-source/v6");
        if let Some(roles) = manifest["roles"].as_array_mut() {
            // Only the seeder touches no `Label`; the roles whose operations
            // the new policy would protect without selecting it are dropped.
            roles.retain(|role| role["name"] == SEEDER_ROLE);
            for role in roles.iter_mut() {
                if role.get("row_policies").is_none() {
                    role["row_policies"] = serde_json::json!([]);
                }
            }
            roles.push(serde_json::json!({
                "name": FACT_ROLE,
                "environment": "development",
                "tenant_scope": "global",
                "queries": [],
                "commands": ["CreateLabel"],
                "event_streams": [],
                "watch_queries": [],
                "agent_subscriptions": [],
                "row_policies": ["LabelAccess"]
            }));
        }
    })?;
    relock(harness, app_dir)
}

/// Narrows `TicketDeskSeeder` so its compiled role identity changes while it
/// keeps `CreateOrganization`.
fn change_seeder_role(harness: &Harness, app_dir: &Path) -> TestResult<()> {
    edit_manifest(app_dir, |manifest| {
        if let Some(roles) = manifest["roles"].as_array_mut() {
            for role in roles {
                if role["name"] == SEEDER_ROLE {
                    role["commands"] = serde_json::json!(["CreateOrganization", "CreateUser"]);
                }
            }
        }
    })?;
    relock(harness, app_dir)
}
