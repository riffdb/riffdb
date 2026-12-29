//! Per-database `Service` and `discovery.k8s.io/v1` `EndpointSlice` routing
//! (`ADR-0443` Decision 2).
//!
//! Uses selector-less Services backed by operator-managed `EndpointSlice`
//! objects so each `RiffDBDatabase` routes `<db>-primary` and `<db>-followers`
//! cleanly for both standalone pools (`1..=512` DBs) and multi-DB Raft clusters
//! without accumulating unbounded labels on Pod objects.

use std::collections::BTreeMap;

use k8s_openapi::api::core::v1::{ObjectReference, Service, ServicePort, ServiceSpec};
use k8s_openapi::api::discovery::v1::{Endpoint, EndpointConditions, EndpointPort, EndpointSlice};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;

use crate::ports::{KubeStore, PortError};
use crate::tls::cluster_labels;

/// One backend Pod target to publish inside a database `EndpointSlice`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EndpointBackend {
    /// Pod IPv4 or IPv6 address.
    pub pod_ip: String,
    /// Pod metadata name.
    pub pod_name: String,
    /// Whether this Pod currently passes authenticated readiness for the database.
    pub ready: bool,
}

/// Canonical primary Service name for a `RiffDBDatabase`.
#[must_use]
pub fn primary_service_name(database_cr_name: &str) -> String {
    format!("{database_cr_name}-primary")
}

/// Canonical followers Service name for a `RiffDBDatabase`.
#[must_use]
pub fn followers_service_name(database_cr_name: &str) -> String {
    format!("{database_cr_name}-followers")
}

/// Reconciles selector-less `<db>-primary` and `<db>-followers` Services and
/// their corresponding `EndpointSlice` objects.
#[allow(clippy::too_many_arguments)]
pub async fn reconcile_database_endpoints(
    store: &dyn KubeStore,
    namespace: &str,
    cluster_name: &str,
    database_cr_name: &str,
    port: u16,
    primary_backend: Option<&EndpointBackend>,
    follower_backends: &[EndpointBackend],
) -> Result<(String, String), PortError> {
    let primary_svc_name = primary_service_name(database_cr_name);
    let followers_svc_name = followers_service_name(database_cr_name);

    store
        .upsert_service(
            namespace,
            build_selectorless_service(
                namespace,
                cluster_name,
                database_cr_name,
                &primary_svc_name,
                "primary",
                port,
            ),
        )
        .await?;
    store
        .upsert_service(
            namespace,
            build_selectorless_service(
                namespace,
                cluster_name,
                database_cr_name,
                &followers_svc_name,
                "followers",
                port,
            ),
        )
        .await?;

    let primary_list: Vec<EndpointBackend> = primary_backend.into_iter().cloned().collect();
    store
        .upsert_endpoint_slice(
            namespace,
            build_endpoint_slice(
                namespace,
                cluster_name,
                database_cr_name,
                &primary_svc_name,
                port,
                &primary_list,
            ),
        )
        .await?;
    store
        .upsert_endpoint_slice(
            namespace,
            build_endpoint_slice(
                namespace,
                cluster_name,
                database_cr_name,
                &followers_svc_name,
                port,
                follower_backends,
            ),
        )
        .await?;

    Ok((primary_svc_name, followers_svc_name))
}

fn build_selectorless_service(
    namespace: &str,
    cluster_name: &str,
    database_cr_name: &str,
    service_name: &str,
    role: &str,
    port: u16,
) -> Service {
    let mut labels = cluster_labels(cluster_name, "database-service");
    labels.insert(
        "riffdb.dev/database".to_owned(),
        database_cr_name.to_owned(),
    );
    labels.insert("riffdb.dev/service-role".to_owned(), role.to_owned());

    Service {
        metadata: ObjectMeta {
            name: Some(service_name.to_owned()),
            namespace: Some(namespace.to_owned()),
            labels: Some(labels),
            ..ObjectMeta::default()
        },
        spec: Some(ServiceSpec {
            selector: None,
            ports: Some(vec![ServicePort {
                name: Some("grpc-tls".to_owned()),
                port: i32::from(port),
                protocol: Some("TCP".to_owned()),
                target_port: Some(IntOrString::Int(i32::from(port))),
                ..ServicePort::default()
            }]),
            ..ServiceSpec::default()
        }),
        ..Service::default()
    }
}

fn build_endpoint_slice(
    namespace: &str,
    cluster_name: &str,
    database_cr_name: &str,
    service_name: &str,
    port: u16,
    backends: &[EndpointBackend],
) -> EndpointSlice {
    let mut labels: BTreeMap<String, String> = cluster_labels(cluster_name, "database-endpoints");
    labels.insert(
        "kubernetes.io/service-name".to_owned(),
        service_name.to_owned(),
    );
    labels.insert(
        "endpointslice.kubernetes.io/managed-by".to_owned(),
        "riffdb-operator".to_owned(),
    );
    labels.insert(
        "riffdb.dev/database".to_owned(),
        database_cr_name.to_owned(),
    );

    let address_type = if backends.iter().any(|b| b.pod_ip.contains(':')) {
        "IPv6"
    } else {
        "IPv4"
    };

    let mut sorted = backends.to_vec();
    sorted.sort_by(|a, b| a.pod_name.cmp(&b.pod_name));

    let endpoints = sorted
        .into_iter()
        .map(|backend| Endpoint {
            addresses: vec![backend.pod_ip],
            conditions: Some(EndpointConditions {
                ready: Some(backend.ready),
                serving: Some(backend.ready),
                terminating: Some(false),
            }),
            target_ref: Some(ObjectReference {
                kind: Some("Pod".to_owned()),
                name: Some(backend.pod_name),
                namespace: Some(namespace.to_owned()),
                ..ObjectReference::default()
            }),
            ..Endpoint::default()
        })
        .collect();

    EndpointSlice {
        metadata: ObjectMeta {
            name: Some(format!("{service_name}-ep")),
            namespace: Some(namespace.to_owned()),
            labels: Some(labels),
            ..ObjectMeta::default()
        },
        address_type: address_type.to_owned(),
        endpoints,
        ports: Some(vec![EndpointPort {
            name: Some("grpc-tls".to_owned()),
            port: Some(i32::from(port)),
            protocol: Some("TCP".to_owned()),
            ..EndpointPort::default()
        }]),
    }
}
