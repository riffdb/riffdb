//! Raft cluster headless member Service, peer-scoped `NetworkPolicy`
//! (`ADR-0393` Decision 12), and quorum-aware `PodDisruptionBudget` builders.

use std::collections::BTreeMap;

use k8s_openapi::api::core::v1::{Service, ServicePort, ServiceSpec};
use k8s_openapi::api::networking::v1::{
    IPBlock, NetworkPolicy, NetworkPolicyEgressRule, NetworkPolicyIngressRule, NetworkPolicyPeer,
    NetworkPolicyPort, NetworkPolicySpec,
};
use k8s_openapi::api::policy::v1::{PodDisruptionBudget, PodDisruptionBudgetSpec};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{LabelSelector, ObjectMeta};
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;

use crate::crd::cluster::NetworkPolicyPeerSpec;
use crate::crd::{ClusterMode, RiffDBClusterSpec};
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

/// Reconciles the strict Ingress + Egress `NetworkPolicy` for a standalone cluster (`ADR-0445` Decision 3).
pub async fn reconcile_standalone_network(
    store: &dyn KubeStore,
    namespace: &str,
    cluster_name: &str,
    spec: &RiffDBClusterSpec,
) -> Result<(), PortError> {
    store
        .upsert_network_policy(
            namespace,
            build_cluster_network_policy(namespace, cluster_name, spec, &[]),
        )
        .await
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

fn peer_spec_to_k8s(peer: &NetworkPolicyPeerSpec) -> NetworkPolicyPeer {
    let ip_block = peer.cidr.as_ref().map(|cidr| {
        let trimmed = cidr.trim().to_owned();
        // Never allow link-local metadata IP (169.254.169.254) even on broad 0.0.0.0/0 egress.
        let except = if trimmed == "0.0.0.0/0" {
            Some(vec!["169.254.0.0/16".to_owned()])
        } else {
            None
        };
        IPBlock {
            cidr: trimmed,
            except,
        }
    });
    let namespace_selector = (!peer.namespace_selector.is_empty()).then(|| LabelSelector {
        match_labels: Some(peer.namespace_selector.clone()),
        ..LabelSelector::default()
    });
    let pod_selector = (!peer.pod_selector.is_empty()).then(|| LabelSelector {
        match_labels: Some(peer.pod_selector.clone()),
        ..LabelSelector::default()
    });
    NetworkPolicyPeer {
        ip_block,
        namespace_selector,
        pod_selector,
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

    let mut app_ports = vec![NetworkPolicyPort {
        port: Some(IntOrString::Int(i32::from(spec.listener.port))),
        protocol: Some("TCP".to_owned()),
        ..NetworkPolicyPort::default()
    }];
    if let Some(http) = spec.listener.http.as_ref().filter(|l| l.enabled) {
        app_ports.push(NetworkPolicyPort {
            port: Some(IntOrString::Int(i32::from(http.port))),
            protocol: Some("TCP".to_owned()),
            ..NetworkPolicyPort::default()
        });
    }
    if let Some(mcp) = spec.listener.mcp.as_ref().filter(|l| l.enabled) {
        app_ports.push(NetworkPolicyPort {
            port: Some(IntOrString::Int(i32::from(mcp.port))),
            protocol: Some("TCP".to_owned()),
            ..NetworkPolicyPort::default()
        });
    }

    let app_ingress_from = if spec.network.allowed_ingress_peers.is_empty() {
        None
    } else {
        Some(
            spec.network
                .allowed_ingress_peers
                .iter()
                .map(peer_spec_to_k8s)
                .collect(),
        )
    };

    let mut ingress = vec![NetworkPolicyIngressRule {
        ports: Some(app_ports),
        from: app_ingress_from,
    }];

    // Cluster listener port (7444) admits ONLY active member pods of this cluster (`ADR-0393`).
    let mut sorted_instances = active_instance_names.to_vec();
    sorted_instances.sort();
    sorted_instances.dedup();
    if spec.topology.mode == ClusterMode::Raft && !sorted_instances.is_empty() {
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

    let mut policy_types = vec!["Ingress".to_owned()];
    let egress = if spec.network.enforce_strict_egress {
        policy_types.push("Egress".to_owned());
        let mut rules = vec![
            // Always allow cluster DNS resolution (UDP/TCP 53 to kube-system).
            NetworkPolicyEgressRule {
                ports: Some(vec![
                    NetworkPolicyPort {
                        port: Some(IntOrString::Int(53)),
                        protocol: Some("UDP".to_owned()),
                        ..NetworkPolicyPort::default()
                    },
                    NetworkPolicyPort {
                        port: Some(IntOrString::Int(53)),
                        protocol: Some("TCP".to_owned()),
                        ..NetworkPolicyPort::default()
                    },
                ]),
                to: Some(vec![NetworkPolicyPeer {
                    namespace_selector: Some(LabelSelector {
                        match_labels: Some(BTreeMap::from([(
                            "kubernetes.io/metadata.name".to_owned(),
                            "kube-system".to_owned(),
                        )])),
                        ..LabelSelector::default()
                    }),
                    ..NetworkPolicyPeer::default()
                }]),
            },
        ];

        // Allow intra-cluster Raft member-to-member RPC egress.
        if spec.topology.mode == ClusterMode::Raft {
            rules.push(NetworkPolicyEgressRule {
                ports: Some(vec![
                    NetworkPolicyPort {
                        port: Some(IntOrString::Int(i32::from(spec.listener.cluster_port))),
                        protocol: Some("TCP".to_owned()),
                        ..NetworkPolicyPort::default()
                    },
                    NetworkPolicyPort {
                        port: Some(IntOrString::Int(i32::from(spec.listener.port))),
                        protocol: Some("TCP".to_owned()),
                        ..NetworkPolicyPort::default()
                    },
                ]),
                to: Some(vec![NetworkPolicyPeer {
                    pod_selector: Some(LabelSelector {
                        match_labels: Some(pod_selector_labels.clone()),
                        ..LabelSelector::default()
                    }),
                    ..NetworkPolicyPeer::default()
                }]),
            });
        }

        // Append operator-configured bounded egress allowlist rules (e.g. S3/RustFS).
        for rule in &spec.network.allowed_egress_rules {
            let ports = if rule.ports.is_empty() {
                None
            } else {
                Some(
                    rule.ports
                        .iter()
                        .map(|port| NetworkPolicyPort {
                            port: Some(IntOrString::Int(i32::from(*port))),
                            protocol: Some("TCP".to_owned()),
                            ..NetworkPolicyPort::default()
                        })
                        .collect(),
                )
            };
            rules.push(NetworkPolicyEgressRule {
                ports,
                to: Some(vec![peer_spec_to_k8s(&rule.peer)]),
            });
        }
        Some(rules)
    } else {
        None
    };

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
            policy_types: Some(policy_types),
            ingress: Some(ingress),
            egress,
        }),
    }
}
