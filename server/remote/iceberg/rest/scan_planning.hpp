#pragma once

#include "iresearch/common/types.hpp"
#include "iresearch/iceberg/core/metadata/iceberg_file_identity.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"

#include "iresearch/iceberg/core/metadata/manifest/iceberg_manifest_list.hpp"
#include "iresearch/iceberg/rest_catalog/objects/plan_table_scan_request.hpp"
#include "iresearch/iceberg/rest_catalog/objects/storage_credential.hpp"

namespace duckdb {

class ClientContext;
class IcebergCatalog;
struct IcebergTable;

struct IcebergServerSideScanPlan {
	std::vector<IcebergManifestListEntry> data_manifests;
	std::vector<IcebergManifestListEntry> delete_manifests;
	//! data-file path -> file identities explicitly referenced by its FileScanTask.
	irs::containers::NodeHashMap<std::string, irs::containers::NodeHashSet<IcebergFileIdentity, IcebergFileIdentityHash>> delete_files_by_data_file;
	std::vector<rest_api_objects::StorageCredential> storage_credentials;
	std::optional<std::string> plan_id;
};

class IcebergServerSideScanPlanning {
public:
	static constexpr const char *PLAN_ENDPOINT = "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan";
	static constexpr const char *FETCH_ENDPOINT =
	    "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}";
	static constexpr const char *CANCEL_ENDPOINT =
	    "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}/plan/{plan-id}";
	static constexpr const char *TASKS_ENDPOINT = "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/tasks";
	static constexpr const char *CREDENTIALS_ENDPOINT =
	    "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials";

	//! Returns false only when the server explicitly declines planning with HTTP 406.
	static bool Plan(ClientContext &context, IcebergTable &table_info, rest_api_objects::PlanTableScanRequest request,
	                 IcebergServerSideScanPlan &result);
};

} // namespace duckdb
