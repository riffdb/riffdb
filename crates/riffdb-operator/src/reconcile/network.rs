//! Raft cluster headless member Service, peer-scoped `NetworkPolicy`
//! (`ADR-0393` Decision 12), and quorum-aware `PodDisruptionBudget` builders.

use std::collections::BTreeMap;

use k8s_openapi::api::core::v1::{Service, ServicePort, ServiceSpec};
use k8s_openapi::api::networking::v1::{
    NetworkPolicy, NetworkPolicyIngressRule, NetworkPolicyPeer, NetworkPolicyPort,
    NetworkPolicySpec,
};
use k8s_openapi::api::policy::v1::{PodDisruptionBudget, PodDisruptionBudgetSpec};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{LabelSelector, ObjectMeta};
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;

use crate::crd::RiffDBClusterSpec;
use crate::ports::{KubeStore, PortError};
use crate::tls::cluster_labels;

/// Canonical headless member Service name (`<cluster>-members`).
///
/// Every Raft pod sets `hostname: <instance>` and `subdomain: <cluster>-members`,
/// yielding stable DNS `<instance>.<cluster>-members.<namespace>.svc` even before
/// the pod passes application readiness (`publishNotReadyAddresses: true`).
#[must_use]
pub fn members_headless_service_name(cluster_name: &str) -> String {
    format!("{cluster_name}-members")
}

/// Canonical `tls_identity` DNS name for one Raft instance.
#[must_use]
pub fn member_tls_identity_dns(namespace: &str, cluster_name: &str, instance_name: &str) -> String {
    format!(
        "{instance_name}.{}.{namespace}.svc",
        members_headless_service_name(cluster_name)
    )
}

/// Reconciles the headless `<cluster>-members` Service and peer-scoped cluster `NetworkPolicy`.
pub async fn reconcile_raft_network(
    store: &dyn KubeStore,
    namespace: &str,
    cluster_name: &str,
    spec: &RiffDBClusterSpec,
    active_instance_names: &[String],
) -> Result<(), PortError> {
    store
        .upsert_service(
            namespace,
            build_members_headless_service(namespace, cluster_name, spec),
        )
        .await?;
    store
        .upsert_network_policy(
            namespace,
            build_cluster_network_policy(namespace, cluster_name, spec, active_instance_names),
        )
        .await?;
    Ok(())
}

/// Reconciles a quorum-aware `PodDisruptionBudget` for a Raft cluster (`WP-1046`).
///
/// Allows at most 1 voluntary disruption when every voter is healthy (`maxUnavailable: 1`),
/// and locks voluntary disruptions to `0` whenever quorum is degraded or a rollout/quarantine
/// is active so node drains can never strip Raft quorum.
pub async fn reconcile_quorum_pdb(
    store: &dyn KubeStore,
    namespace: &str,
    cluster_name: &str,
    voters: u16,
    healthy_voters: usize,
    allow_disruption: bool,
) -> Result<(), PortError> {
    let max_unavailable =
        if allow_disruption && voters >= 3 && healthy_voters >= usize::from(voters) {
            1
        } else {
            0
        };

    let mut match_labels = BTreeMap::new();
    match_labels.insert("riffdb.dev/cluster".to_owned(), cluster_name.to_owned());
    match_labels.insert(
        "app.kubernetes.io/component".to_owned(),
        "server".to_owned(),
    );

    let pdb = PodDisruptionBudget {
        metadata: ObjectMeta {
            name: Some(format!("{cluster_name}-quorum")),
            namespace: Some(namespace.to_owned()),
            labels: Some(cluster_labels(cluster_name, "pdb")),
            ..ObjectMeta::default()
        },
        spec: Some(PodDisruptionBudgetSpec {
            max_unavailable: Some(IntOrString::Int(max_unavailable)),
            selector: Some(LabelSelector {
                match_labels: Some(match_labels),
                ..LabelSelector::default()
            }),
            ..PodDisruptionBudgetSpec::default()
        }),
        ..PodDisruptionBudget::default()
    };

    store.upsert_pdb(namespace, pdb).await
}

fn build_members_headless_service(
    namespace: &str,
    cluster_name: &str,
    spec: &RiffDBClusterSpec,
) -> Service {
    let mut selector = BTreeMap::new();
    selector.insert("riffdb.dev/cluster".to_owned(), cluster_name.to_owned());
    selector.insert(
        "app.kubernetes.io/component".to_owned(),
        "server".to_owned(),
    );

    Service {
        metadata: ObjectMeta {
            name: Some(members_headless_service_name(cluster_name)),
            namespace: Some(namespace.to_owned()),
            labels: Some(cluster_labels(cluster_name, "cluster-members")),
            ..ObjectMeta::default()
        },
        spec: Some(ServiceSpec {
            cluster_ip: Some("None".to_owned()),
            publish_not_ready_addresses: Some(true),
            selector: Some(selector),
            ports: Some(vec![
                ServicePort {
                    name: Some("grpc-tls".to_owned()),
                    port: i32::from(spec.listener.port),
                    protocol: Some("TCP".to_owned()),
                    target_port: Some(IntOrString::String("grpc-tls".to_owned())),
                    ..ServicePort::default()
                },
                ServicePort {
                    name: Some("cluster-tls".to_owned()),
                    port: i32::from(spec.listener.cluster_port),
                    protocol: Some("TCP".to_owned()),
                    target_port: Some(IntOrString::String("cluster-tls".to_owned())),
                    ..ServicePort::default()
                },
            ]),
            ..ServiceSpec::default()
        }),
        ..Service::default()
    }
}

fn build_cluster_network_policy(
    namespace: &str,
    cluster_name: &str,
    spec: &RiffDBClusterSpec,
    active_instance_names: &[String],
) -> NetworkPolicy {
    let mut pod_selector_labels = BTreeMap::new();
    pod_selector_labels.insert("riffdb.dev/cluster".to_owned(), cluster_name.to_owned());
    pod_selector_labels.insert(
        "app.kubernetes.io/component".to_owned(),
        "server".to_owned(),
    );

    let mut ingress = vec![NetworkPolicyIngressRule {
        ports: Some(vec![NetworkPolicyPort {
            port: Some(IntOrString::Int(i32::from(spec.listener.port))),
            protocol: Some("TCP".to_owned()),
            ..NetworkPolicyPort::default()
        }]),
        from: None,
    }];

    // Cluster listener port (7444) admits ONLY active member pods of this cluster (`ADR-0393`).
    let mut sorted_instances = active_instance_names.to_vec();
    sorted_instances.sort();
    sorted_instances.dedup();
    if !sorted_instances.is_empty() {
        let peers: Vec<NetworkPolicyPeer> = sorted_instances
            .into_iter()
            .map(|inst| {
                let mut labels = BTreeMap::new();
                labels.insert("riffdb.dev/cluster".to_owned(), cluster_name.to_owned());
                labels.insert(
                    "app.kubernetes.io/component".to_owned(),
                    "server".to_owned(),
                );
                labels.insert("riffdb.dev/instance".to_owned(), inst);
                NetworkPolicyPeer {
                    pod_selector: Some(LabelSelector {
                        match_labels: Some(labels),
                        ..LabelSelector::default()
                    }),
                    ..NetworkPolicyPeer::default()
                }
            })
            .collect();
        ingress.push(NetworkPolicyIngressRule {
            ports: Some(vec![NetworkPolicyPort {
                port: Some(IntOrString::Int(i32::from(spec.listener.cluster_port))),
                protocol: Some("TCP".to_owned()),
                ..NetworkPolicyPort::default()
            }]),
            from: Some(peers),
        });
    }

    NetworkPolicy {
        metadata: ObjectMeta {
            name: Some(format!("{cluster_name}-cluster")),
            namespace: Some(namespace.to_owned()),
            labels: Some(cluster_labels(cluster_name, "network-policy")),
            ..ObjectMeta::default()
        },
        spec: Some(NetworkPolicySpec {
            pod_selector: Some(LabelSelector {
                match_labels: Some(pod_selector_labels),
                ..LabelSelector::default()
            }),
            policy_types: Some(vec!["Ingress".to_owned()]),
            ingress: Some(ingress),
            egress: None,
        }),
    }
}
