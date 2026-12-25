//! Namespace management gRPC service.

use orcher_proto::orcher::v1::{
    namespace_service_server::{NamespaceService as NamespaceServiceTrait, NamespaceServiceServer},
    CreateNamespaceRequest, CreateNamespaceResponse, DeleteNamespaceRequest,
    DeleteNamespaceResponse, DeprecateNamespaceRequest, DeprecateNamespaceResponse,
    GetNamespaceRequest, GetNamespaceResponse, ListNamespacesRequest, ListNamespacesResponse,
    NamespaceInfo, UpdateNamespaceRequest, UpdateNamespaceResponse,
};
use orcher_proto::tonic::{Request, Response, Status};
use orcher_storage::repositories::domains::namespace::NamespaceRepository;
use orcher_storage::repositories::namespace_settings;
use orcher_storage::schema::types::Namespace;
use orcher_storage::traits::domain::NamespaceRepositoryTrait;
use std::sync::Arc;
use tracing::{debug, info};

use crate::grpc::tenant::organization_from_metadata;

/// NamespaceServiceImpl gRPC implementation
///
/// Handles CRUD operations for namespace management.
///
/// Every operation is scoped to the calling organisation when the request
/// names one. A namespace created by a tenant belongs to that tenant, and a
/// tenant listing or reading namespaces sees only its own. Without a tenant —
/// a single-tenant deployment — nothing is scoped and behaviour is as it was.
///
/// This is the same rule the workflow and execution services apply. It was
/// missing here, so a namespace created under one organisation was created
/// under none, and listed for everyone.
pub struct NamespaceServiceImpl {
    namespace_repository: Arc<NamespaceRepository>,
}

impl NamespaceServiceImpl {
    /// Create a new NamespaceServiceImpl
    pub fn new(namespace_repository: Arc<NamespaceRepository>) -> Self {
        Self {
            namespace_repository,
        }
    }

    /// Create a gRPC server for this service
    pub fn into_server(self) -> NamespaceServiceServer<Self> {
        NamespaceServiceServer::new(self)
    }
}

/// Refuse a setting the engine reads given a value it can't read
/// ([`namespace_settings::check`]).
#[allow(clippy::result_large_err)]
fn check_settings<'a>(
    settings: impl Iterator<Item = (&'a String, &'a String)>,
) -> Result<(), Status> {
    for (name, value) in settings {
        namespace_settings::check(name, value).map_err(Status::invalid_argument)?;
    }
    Ok(())
}

/// Refuse a retention period longer than [`Namespace::MAX_RETENTION_DAYS`],
/// in either field: an update still applies the older one.
#[allow(clippy::result_large_err)]
fn refuse_past_max_retention(
    retention_days: Option<i32>,
    retention_period_days: i32,
) -> Result<(), Status> {
    let max = Namespace::MAX_RETENTION_DAYS;
    if retention_days.is_some_and(|days| days > max) || retention_period_days > max {
        return Err(Status::invalid_argument(format!(
            "A retention period can be at most {max} days"
        )));
    }
    Ok(())
}

/// Validate a namespace name format
#[allow(clippy::result_large_err)]
fn validate_namespace_name(name: &str) -> Result<(), Status> {
    if name.is_empty() || name.len() > 100 {
        return Err(Status::invalid_argument(
            "Namespace name must be between 1 and 100 characters",
        ));
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err(Status::invalid_argument(
            "Namespace name can only contain alphanumeric characters, hyphens, and underscores",
        ));
    }
    Ok(())
}

/// Convert a storage Namespace to a proto NamespaceInfo
fn namespace_to_info(ns: &Namespace) -> NamespaceInfo {
    NamespaceInfo {
        name: ns.name.clone(),
        status: ns.status.clone(),
        description: ns.description.clone(),
        owner_email: ns.owner_email.clone().unwrap_or_default(),
        // The period stored, applied or not; retention_days says which.
        retention_period_days: ns.retention_period_days,
        retention_days: ns.retention_days(),
        data: serde_json::from_value::<std::collections::HashMap<String, String>>(ns.data.clone())
            .unwrap_or_default(),
        created_at: Some(prost_types::Timestamp {
            seconds: ns.created_at.timestamp(),
            nanos: ns.created_at.timestamp_subsec_nanos() as i32,
        }),
        updated_at: Some(prost_types::Timestamp {
            seconds: ns.updated_at.timestamp(),
            nanos: ns.updated_at.timestamp_subsec_nanos() as i32,
        }),
    }
}

#[orcher_proto::tonic::async_trait]
impl NamespaceServiceTrait for NamespaceServiceImpl {
    async fn create_namespace(
        &self,
        request: Request<CreateNamespaceRequest>,
    ) -> Result<Response<CreateNamespaceResponse>, Status> {
        let organization_id = organization_from_metadata(request.metadata());
        let req = request.into_inner();
        debug!("CreateNamespace: name={}", req.name);

        validate_namespace_name(&req.name)?;

        if req.retention_days.is_some_and(|days| days <= 0) {
            return Err(Status::invalid_argument(
                "retention_days must be more than 0; leave it unset for the engine's retention period",
            ));
        }
        if req.retention_period_days < 0 {
            return Err(Status::invalid_argument(
                "Retention period must be a positive number of days",
            ));
        }
        refuse_past_max_retention(req.retention_days, req.retention_period_days)?;

        // Unique within the organisation, not globally: two tenants may each
        // have a `development`.
        if self
            .namespace_repository
            .exists(&req.name, organization_id.as_ref())
            .await
            .map_err(|e| Status::internal(format!("Failed to check namespace: {}", e)))?
        {
            return Err(Status::already_exists(format!(
                "Namespace '{}' already exists",
                req.name
            )));
        }

        // Only retention_days applies. Released clients fill the older
        // retention_period_days with a default nobody chose, so it is kept
        // but the namespace follows the engine's period.
        let mut ns = Namespace::new(req.name.clone(), req.retention_days.unwrap_or(0));
        if req.retention_days.is_none() && req.retention_period_days > 0 {
            ns.retention_period_days = req.retention_period_days;
        }
        ns.organization_id = organization_id;
        ns.description = req.description;
        ns.owner_email = if req.owner_email.is_empty() {
            None
        } else {
            Some(req.owner_email)
        };
        check_settings(req.data.iter())?;
        if !req.data.is_empty() {
            ns.data = serde_json::to_value(&req.data)
                .map_err(|e| Status::internal(format!("Failed to serialize data: {}", e)))?;
        }

        let created = self
            .namespace_repository
            .create(ns)
            .await
            .map_err(|e| Status::internal(format!("Failed to create namespace: {}", e)))?;

        info!("Namespace created: name={}", req.name);

        Ok(Response::new(CreateNamespaceResponse {
            namespace: Some(namespace_to_info(&created)),
        }))
    }

    async fn get_namespace(
        &self,
        request: Request<GetNamespaceRequest>,
    ) -> Result<Response<GetNamespaceResponse>, Status> {
        let organization_id = organization_from_metadata(request.metadata());
        let req = request.into_inner();
        debug!("GetNamespace: name={}", req.name);

        let ns = self
            .namespace_repository
            .get_by_name(&req.name, organization_id.as_ref())
            .await
            .map_err(|e| Status::internal(format!("Failed to get namespace: {}", e)))?
            .ok_or_else(|| Status::not_found(format!("Namespace '{}' not found", req.name)))?;

        Ok(Response::new(GetNamespaceResponse {
            namespace: Some(namespace_to_info(&ns)),
        }))
    }

    async fn list_namespaces(
        &self,
        request: Request<ListNamespacesRequest>,
    ) -> Result<Response<ListNamespacesResponse>, Status> {
        let organization_id = organization_from_metadata(request.metadata());
        let req = request.into_inner();
        let limit = if req.page_size > 0 {
            req.page_size as i64
        } else {
            100
        };
        let offset = req.page_offset.max(0) as i64;

        debug!("ListNamespaces: limit={}, offset={}", limit, offset);

        let namespaces = self
            .namespace_repository
            .list(organization_id.as_ref(), limit, offset)
            .await
            .map_err(|e| Status::internal(format!("Failed to list namespaces: {}", e)))?;

        let total_count = self
            .namespace_repository
            .count(organization_id.as_ref())
            .await
            .map_err(|e| Status::internal(format!("Failed to count namespaces: {}", e)))?;

        Ok(Response::new(ListNamespacesResponse {
            namespaces: namespaces.iter().map(namespace_to_info).collect(),
            total_count,
        }))
    }

    async fn update_namespace(
        &self,
        request: Request<UpdateNamespaceRequest>,
    ) -> Result<Response<UpdateNamespaceResponse>, Status> {
        let organization_id = organization_from_metadata(request.metadata());
        let req = request.into_inner();
        debug!("UpdateNamespace: name={}", req.name);

        let mut ns = self
            .namespace_repository
            .get_by_name(&req.name, organization_id.as_ref())
            .await
            .map_err(|e| Status::internal(format!("Failed to get namespace: {}", e)))?
            .ok_or_else(|| Status::not_found(format!("Namespace '{}' not found", req.name)))?;

        // Apply updates (empty string = no change for string fields, 0 = no change for int)
        if !req.description.is_empty() {
            ns.description = req.description;
        }
        if !req.owner_email.is_empty() {
            ns.owner_email = Some(req.owner_email);
        }
        refuse_past_max_retention(req.retention_days, req.retention_period_days)?;
        match req.retention_days {
            Some(days) if days < 0 => {
                return Err(Status::invalid_argument(
                    "retention_days must be 0 (the engine's retention period) or more",
                ));
            }
            Some(0) => ns.follow_engine_retention(),
            Some(days) => ns.set_retention_days(days),
            // An update names a period on purpose, so the older field
            // applies here too.
            None if req.retention_period_days > 0 => {
                ns.set_retention_days(req.retention_period_days)
            }
            None => {}
        }
        if !req.data.is_empty() && !(req.set_data.is_empty() && req.remove_data.is_empty()) {
            return Err(Status::invalid_argument(
                "data replaces all of a namespace's data: send set_data and remove_data instead",
            ));
        }
        if let Some(both) = req
            .remove_data
            .iter()
            .find(|key| req.set_data.contains_key(*key))
        {
            return Err(Status::invalid_argument(format!(
                "{both} is in both set_data and remove_data"
            )));
        }
        check_settings(req.data.iter().chain(&req.set_data))?;
        if !req.data.is_empty() {
            ns.data = serde_json::to_value(&req.data)
                .map_err(|e| Status::internal(format!("Failed to serialize data: {}", e)))?;
        }
        // Without data, which replaces the lot, the data is merged key by key
        // into what is stored, in the update's own statement: any other
        // setting, a rate limit of another key among them, keeps its value,
        // whatever another update does meanwhile.
        let merge = req.data.is_empty().then(|| {
            let set: serde_json::Map<String, serde_json::Value> = req
                .set_data
                .into_iter()
                .map(|(key, value)| (key, serde_json::Value::String(value)))
                .collect();
            (set, req.remove_data)
        });

        let updated = match &merge {
            Some((set, remove)) => {
                self.namespace_repository
                    .update_merging_data(ns, set, remove)
                    .await
            }
            None => self.namespace_repository.update(ns).await,
        }
        .map_err(|e| Status::internal(format!("Failed to update namespace: {}", e)))?;

        info!("Namespace updated: name={}", req.name);

        Ok(Response::new(UpdateNamespaceResponse {
            namespace: Some(namespace_to_info(&updated)),
        }))
    }

    async fn deprecate_namespace(
        &self,
        request: Request<DeprecateNamespaceRequest>,
    ) -> Result<Response<DeprecateNamespaceResponse>, Status> {
        let organization_id = organization_from_metadata(request.metadata());
        let req = request.into_inner();
        debug!("DeprecateNamespace: name={}", req.name);

        // Verify it exists
        let ns = self
            .namespace_repository
            .get_by_name(&req.name, organization_id.as_ref())
            .await
            .map_err(|e| Status::internal(format!("Failed to get namespace: {}", e)))?
            .ok_or_else(|| Status::not_found(format!("Namespace '{}' not found", req.name)))?;

        self.namespace_repository
            .update_status(&req.name, organization_id.as_ref(), "deprecated")
            .await
            .map_err(|e| Status::internal(format!("Failed to deprecate namespace: {}", e)))?;

        info!("Namespace deprecated: name={}", req.name);

        let mut info = namespace_to_info(&ns);
        info.status = "deprecated".to_string();

        Ok(Response::new(DeprecateNamespaceResponse {
            namespace: Some(info),
        }))
    }

    async fn delete_namespace(
        &self,
        request: Request<DeleteNamespaceRequest>,
    ) -> Result<Response<DeleteNamespaceResponse>, Status> {
        let organization_id = organization_from_metadata(request.metadata());
        let req = request.into_inner();
        debug!("DeleteNamespace: name={}", req.name);

        // Verify it exists
        self.namespace_repository
            .get_by_name(&req.name, organization_id.as_ref())
            .await
            .map_err(|e| Status::internal(format!("Failed to get namespace: {}", e)))?
            .ok_or_else(|| Status::not_found(format!("Namespace '{}' not found", req.name)))?;

        // Prevent deleting the default namespace
        if req.name == "default" {
            return Err(Status::failed_precondition(
                "Cannot delete the default namespace",
            ));
        }

        self.namespace_repository
            .delete(&req.name, organization_id.as_ref())
            .await
            .map_err(|e| Status::internal(format!("Failed to delete namespace: {}", e)))?;

        info!("Namespace deleted: name={}", req.name);

        Ok(Response::new(DeleteNamespaceResponse {}))
    }
}
