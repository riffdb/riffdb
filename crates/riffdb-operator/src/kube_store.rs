//! Production `KubeStore` implementation backed by `kube::Client` (`ADR-0443`).
//!
//! Uses server-side apply for declarative resources, explicit create/delete for
//! immutable `Pod` and `PersistentVolumeClaim` objects, and redacted zeroizing
//! stream capture for loopback `pods/exec` bootstrap.

use k8s_openapi::api::core::v1::{ConfigMap, PersistentVolumeClaim, Pod, Secret, Service};
use k8s_openapi::api::discovery::v1::EndpointSlice;
use k8s_openapi::api::networking::v1::NetworkPolicy;
use k8s_openapi::api::policy::v1::PodDisruptionBudget;
use kube::Client;
use kube::api::{
    Api, ApiResource, AttachParams, DeleteParams, DynamicObject, GroupVersionKind, Patch,
    PatchParams, PostParams,
};
use serde::Serialize;
use serde_json::Value;
use tokio::io::AsyncReadExt as _;
use zeroize::Zeroizing;

use crate::crd::{
    RiffDBBackup, RiffDBBackupStatus, RiffDBCluster, RiffDBClusterStatus, RiffDBDatabase,
    RiffDBDatabaseStatus, RiffDBRestore, RiffDBRestoreStatus, RiffDBScheduledBackup,
    RiffDBScheduledBackupStatus,
};
use crate::ports::{ExecOutput, KubeStore, PortError, PortFuture};

/// Field-manager identifier used for server-side apply ownership.
const FIELD_MANAGER: &str = "riffdb-operator";

/// Bounded maximum bytes read from loopback `pods/exec` stdout/stderr (256 KiB).
const MAX_EXEC_OUTPUT_BYTES: u64 = 256 * 1024;

/// Production Kubernetes API store implementing `KubeStore`.
#[derive(Clone)]
pub struct KubeApiStore {
    client: Client,
}

impl KubeApiStore {
    /// Wraps an authenticated `kube::Client`.
    #[must_use]
    pub const fn new(client: Client) -> Self {
        Self { client }
    }

    /// Exposes the underlying `kube::Client` for list/watch controller loops.
    #[must_use]
    pub const fn client(&self) -> &Client {
        &self.client
    }
}

fn map_kube_error(err: kube::Error) -> PortError {
    match &err {
        kube::Error::Api(resp) if resp.code == 404 => PortError::NotFound(resp.message.clone()),
        kube::Error::Api(resp) if matches!(resp.code, 400 | 401 | 403 | 422) => {
            PortError::Permanent(format!("Kubernetes API {}: {}", resp.code, resp.message))
        }
        _ => PortError::Transient(format!("Kubernetes API error: {err}")),
    }
}

async fn ssa_upsert<K>(api: &Api<K>, name: &str, obj: &K) -> Result<(), PortError>
where
    K: kube::Resource<DynamicType = ()>
        + Clone
        + serde::de::DeserializeOwned
        + Serialize
        + std::fmt::Debug,
{
    let params = PatchParams::apply(FIELD_MANAGER).force();
    api.patch(name, &params, &Patch::Apply(obj))
        .await
        .map_err(map_kube_error)?;
    Ok(())
}

async fn patch_cr_status<K, S>(api: &Api<K>, name: &str, status: &S) -> Result<(), PortError>
where
    K: kube::Resource<DynamicType = ()>
        + Clone
        + serde::de::DeserializeOwned
        + Serialize
        + std::fmt::Debug,
    S: Serialize,
{
    // Replace the entire `/status` subresource atomically (fetching the current
    // `resourceVersion`) so cleared `Option::None` fields and emptied `BTreeMap`
    // keys such as `inFlightClusterRequestIdsByDatabase` are always removed in
    // etcd instead of retained across merge/apply patches.
    let current = api.get_status(name).await.map_err(map_kube_error)?;
    let mut doc = serde_json::to_value(&current)
        .map_err(|err| PortError::Permanent(format!("failed to serialize CR status: {err}")))?;
    doc["status"] = serde_json::to_value(status)
        .map_err(|err| PortError::Permanent(format!("failed to serialize status body: {err}")))?;
    let updated: K = serde_json::from_value(doc).map_err(|err| {
        PortError::Permanent(format!("failed to decode updated CR status: {err}"))
    })?;
    api.replace_status(name, &PostParams::default(), &updated)
        .await
        .map_err(map_kube_error)?;
    Ok(())
}

impl KubeStore for KubeApiStore {
    fn get_secret<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
    ) -> PortFuture<'a, Option<Secret>> {
        Box::pin(async move {
            let api: Api<Secret> = Api::namespaced(self.client.clone(), namespace);
            api.get_opt(name).await.map_err(map_kube_error)
        })
    }

    fn upsert_secret<'a>(&'a self, namespace: &'a str, secret: Secret) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let name =
                secret.metadata.name.clone().ok_or_else(|| {
                    PortError::Permanent("Secret missing metadata.name".to_owned())
                })?;
            let api: Api<Secret> = Api::namespaced(self.client.clone(), namespace);
            ssa_upsert(&api, &name, &secret).await
        })
    }

    fn get_config_map<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
    ) -> PortFuture<'a, Option<ConfigMap>> {
        Box::pin(async move {
            let api: Api<ConfigMap> = Api::namespaced(self.client.clone(), namespace);
            api.get_opt(name).await.map_err(map_kube_error)
        })
    }

    fn upsert_config_map<'a>(&'a self, namespace: &'a str, cm: ConfigMap) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let name = cm.metadata.name.clone().ok_or_else(|| {
                PortError::Permanent("ConfigMap missing metadata.name".to_owned())
            })?;
            let api: Api<ConfigMap> = Api::namespaced(self.client.clone(), namespace);
            ssa_upsert(&api, &name, &cm).await
        })
    }

    fn get_pod<'a>(&'a self, namespace: &'a str, name: &'a str) -> PortFuture<'a, Option<Pod>> {
        Box::pin(async move {
            let api: Api<Pod> = Api::namespaced(self.client.clone(), namespace);
            api.get_opt(name).await.map_err(map_kube_error)
        })
    }

    fn create_pod<'a>(&'a self, namespace: &'a str, pod: Pod) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let api: Api<Pod> = Api::namespaced(self.client.clone(), namespace);
            match api.create(&PostParams::default(), &pod).await {
                Ok(_) => Ok(()),
                Err(kube::Error::Api(resp)) if resp.code == 409 => Ok(()),
                Err(err) => Err(map_kube_error(err)),
            }
        })
    }

    fn delete_pod<'a>(&'a self, namespace: &'a str, name: &'a str) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let api: Api<Pod> = Api::namespaced(self.client.clone(), namespace);
            match api.delete(name, &DeleteParams::default()).await {
                Ok(_) => Ok(()),
                Err(kube::Error::Api(resp)) if resp.code == 404 => Ok(()),
                Err(err) => Err(map_kube_error(err)),
            }
        })
    }

    fn get_pvc<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
    ) -> PortFuture<'a, Option<PersistentVolumeClaim>> {
        Box::pin(async move {
            let api: Api<PersistentVolumeClaim> = Api::namespaced(self.client.clone(), namespace);
            api.get_opt(name).await.map_err(map_kube_error)
        })
    }

    fn create_pvc<'a>(
        &'a self,
        namespace: &'a str,
        pvc: PersistentVolumeClaim,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let api: Api<PersistentVolumeClaim> = Api::namespaced(self.client.clone(), namespace);
            match api.create(&PostParams::default(), &pvc).await {
                Ok(_) => Ok(()),
                Err(kube::Error::Api(resp)) if resp.code == 409 => Ok(()),
                Err(err) => Err(map_kube_error(err)),
            }
        })
    }

    fn patch_pvc_size<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
        size: &'a str,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let api: Api<PersistentVolumeClaim> = Api::namespaced(self.client.clone(), namespace);
            let patch = serde_json::json!({
                "spec": {
                    "resources": {
                        "requests": {
                            "storage": size
                        }
                    }
                }
            });
            api.patch(name, &PatchParams::default(), &Patch::Merge(&patch))
                .await
                .map(|_| ())
                .map_err(map_kube_error)
        })
    }

    fn upsert_service<'a>(&'a self, namespace: &'a str, service: Service) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let name =
                service.metadata.name.clone().ok_or_else(|| {
                    PortError::Permanent("Service missing metadata.name".to_owned())
                })?;
            let api: Api<Service> = Api::namespaced(self.client.clone(), namespace);
            ssa_upsert(&api, &name, &service).await
        })
    }

    fn upsert_endpoint_slice<'a>(
        &'a self,
        namespace: &'a str,
        slice: EndpointSlice,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let name = slice.metadata.name.clone().ok_or_else(|| {
                PortError::Permanent("EndpointSlice missing metadata.name".to_owned())
            })?;
            let api: Api<EndpointSlice> = Api::namespaced(self.client.clone(), namespace);
            ssa_upsert(&api, &name, &slice).await
        })
    }

    fn upsert_network_policy<'a>(
        &'a self,
        namespace: &'a str,
        policy: NetworkPolicy,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let name = policy.metadata.name.clone().ok_or_else(|| {
                PortError::Permanent("NetworkPolicy missing metadata.name".to_owned())
            })?;
            let api: Api<NetworkPolicy> = Api::namespaced(self.client.clone(), namespace);
            ssa_upsert(&api, &name, &policy).await
        })
    }

    fn upsert_pdb<'a>(
        &'a self,
        namespace: &'a str,
        pdb: PodDisruptionBudget,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let name = pdb.metadata.name.clone().ok_or_else(|| {
                PortError::Permanent("PodDisruptionBudget missing metadata.name".to_owned())
            })?;
            let api: Api<PodDisruptionBudget> = Api::namespaced(self.client.clone(), namespace);
            ssa_upsert(&api, &name, &pdb).await
        })
    }

    fn upsert_cert_manager_certificate<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
        manifest: Value,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let gvk = GroupVersionKind::gvk("cert-manager.io", "v1", "Certificate");
            let ar = ApiResource::from_gvk(&gvk);
            let api: Api<DynamicObject> = Api::namespaced_with(self.client.clone(), namespace, &ar);
            let params = PatchParams::apply(FIELD_MANAGER).force();
            api.patch(name, &params, &Patch::Apply(&manifest))
                .await
                .map_err(map_kube_error)?;
            Ok(())
        })
    }

    fn exec_in_pod<'a>(
        &'a self,
        namespace: &'a str,
        pod_name: &'a str,
        container_name: &'a str,
        command: Vec<String>,
    ) -> PortFuture<'a, ExecOutput> {
        Box::pin(async move {
            let api: Api<Pod> = Api::namespaced(self.client.clone(), namespace);
            let ap = AttachParams::default()
                .container(container_name)
                .stdin(false)
                .stdout(true)
                .stderr(true)
                .tty(false);
            let mut attached = api
                .exec(pod_name, command, &ap)
                .await
                .map_err(map_kube_error)?;

            let mut stdout_buf = Zeroizing::new(Vec::new());
            if let Some(stdout) = attached.stdout() {
                stdout
                    .take(MAX_EXEC_OUTPUT_BYTES)
                    .read_to_end(&mut stdout_buf)
                    .await
                    .map_err(|err| {
                        PortError::Transient(format!("exec stdout read error: {err}"))
                    })?;
            }
            let mut stderr_buf = Zeroizing::new(Vec::new());
            if let Some(stderr) = attached.stderr() {
                stderr
                    .take(MAX_EXEC_OUTPUT_BYTES)
                    .read_to_end(&mut stderr_buf)
                    .await
                    .map_err(|err| {
                        PortError::Transient(format!("exec stderr read error: {err}"))
                    })?;
            }
            let status_fut = attached.take_status();
            let _ = attached.join().await;
            let exit_code = match status_fut {
                Some(fut) => match fut.await {
                    Some(st) if st.status.as_deref() == Some("Success") => 0,
                    Some(_) => 1,
                    None => 0,
                },
                None => 0,
            };

            let stdout = Zeroizing::new(String::from_utf8_lossy(&stdout_buf).into_owned());
            let stderr = Zeroizing::new(String::from_utf8_lossy(&stderr_buf).into_owned());
            Ok(ExecOutput {
                stdout,
                stderr,
                exit_code,
            })
        })
    }

    fn patch_cluster_status<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
        status: RiffDBClusterStatus,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let api: Api<RiffDBCluster> = Api::namespaced(self.client.clone(), namespace);
            patch_cr_status(&api, name, &status).await
        })
    }

    fn patch_database_status<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
        status: RiffDBDatabaseStatus,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let api: Api<RiffDBDatabase> = Api::namespaced(self.client.clone(), namespace);
            patch_cr_status(&api, name, &status).await
        })
    }

    fn patch_backup_status<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
        status: RiffDBBackupStatus,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let api: Api<RiffDBBackup> = Api::namespaced(self.client.clone(), namespace);
            patch_cr_status(&api, name, &status).await
        })
    }

    fn create_backup<'a>(&'a self, namespace: &'a str, backup: RiffDBBackup) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let api: Api<RiffDBBackup> = Api::namespaced(self.client.clone(), namespace);
            match api.create(&PostParams::default(), &backup).await {
                Ok(_) => Ok(()),
                Err(kube::Error::Api(resp)) if resp.code == 409 => Ok(()),
                Err(err) => Err(map_kube_error(err)),
            }
        })
    }

    fn delete_backup<'a>(&'a self, namespace: &'a str, name: &'a str) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let api: Api<RiffDBBackup> = Api::namespaced(self.client.clone(), namespace);
            match api.delete(name, &DeleteParams::default()).await {
                Ok(_) => Ok(()),
                Err(kube::Error::Api(resp)) if resp.code == 404 => Ok(()),
                Err(err) => Err(map_kube_error(err)),
            }
        })
    }

    fn patch_scheduled_backup_status<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
        status: RiffDBScheduledBackupStatus,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let api: Api<RiffDBScheduledBackup> = Api::namespaced(self.client.clone(), namespace);
            patch_cr_status(&api, name, &status).await
        })
    }

    fn patch_restore_status<'a>(
        &'a self,
        namespace: &'a str,
        name: &'a str,
        status: RiffDBRestoreStatus,
    ) -> PortFuture<'a, ()> {
        Box::pin(async move {
            let api: Api<RiffDBRestore> = Api::namespaced(self.client.clone(), namespace);
            patch_cr_status(&api, name, &status).await
        })
    }
}
