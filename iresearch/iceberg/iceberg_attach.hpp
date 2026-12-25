#pragma once

#include <string>
#include <optional>
#include "iresearch/common/named_parameter_map.hpp"
#include "iresearch/storage/storage_extension.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/client_context.hpp"

namespace duckdb {

enum class IcebergEndpointType : uint8_t { AWS_S3TABLES, AWS_GLUE, INVALID };

enum class IcebergAuthorizationType : uint8_t { OAUTH2, SIGV4, NONE, INVALID };

enum class IRCAccessDelegationMode : uint8_t { NONE, VENDED_CREDENTIALS };

//! Whether listing the tables of a schema also resolves their columns.
//! LAZY surfaces a placeholder entry per table and only loads a table when it is actually referenced.
//! EAGER issues a LoadTable request for every listed table, so 'SHOW ALL TABLES' and
//! 'information_schema.columns' report real columns, at the cost of one request per table.
enum class IcebergTableResolution : uint8_t { LAZY, EAGER };

struct IcebergAttachOptions {
	std::string catalog_uri;
	std::string warehouse;
	std::string secret;
	std::string name;
	// some catalogs do not yet support stage create
	bool stage_create_tables = true;
	// some catalogs reject the multi-table transactions/commit endpoint; opt out of it here
	bool disable_multi_table_commit = false;
	// some catalogs fully initialize metadata during non-staged CREATE TABLE and reject follow-up metadata updates
	bool skip_create_table_metadata_updates = false;
	// if the catalog allows manual cleaning up of storage files.
	bool remove_files_on_delete = true;
	bool support_nested_namespaces = false;
	bool encode_entire_prefix = false;
	// in rest api spec, purge requested defaults to false.
	bool purge_requested = false;
	// some catalogs (e.g. AWS Glue) do not assign a table location server-side; derive one from the namespace's
	// 'location' property
	bool default_table_location_from_namespace = false;
	// load the authoritative table metadata from the LoadTableResult's 'metadata-location' instead of
	// the embedded response metadata, see duckdb-iceberg#1403
	bool use_metadata_location = false;
	IcebergTableResolution table_resolution = IcebergTableResolution::LAZY;
	IRCAccessDelegationMode access_mode = IRCAccessDelegationMode::VENDED_CREDENTIALS;
	IcebergAuthorizationType authorization_type = IcebergAuthorizationType::INVALID;
	irs::containers::NodeHashMap<std::string, Value> options;
	// max staleness for cached table metadata in minutes (optional - if not set, always request fresh metadata)
	optional_idx max_table_staleness_micros;
};

irs::containers::NodeHashMap<std::string, Value> NormalizeIcebergAttachOptions(const irs::containers::NodeHashMap<std::string, Value> &options);

struct IcebergAttach {
	static std::unique_ptr<Catalog> Attach(optional_ptr<StorageExtensionInfo> storage_info, ClientContext &context,
	                                  AttachedDatabase &db, const std::string &name, AttachInfo &info,
	                                  AttachOptions &options);
};

} // namespace duckdb
