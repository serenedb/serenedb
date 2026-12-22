#pragma once

#include <optional>
#include "server/session/client_context.hpp"
#include "server/function/copy_function.hpp"

#include "server/remote/iceberg/metadata/manifest_list.hpp"
#include "server/remote/iceberg/metadata/manifest.hpp"
#include "server/remote/iceberg/metadata/snapshot.hpp"
#include "iresearch/iceberg/rest_catalog/objects/add_snapshot_update.hpp"
#include "server/remote/iceberg/rest/metadata_update.hpp"
#include "server/remote/iceberg/rest/table_requirement.hpp"
#include "server/remote/iceberg/rest/add_snapshot.hpp"
#include "server/remote/iceberg/rest/table_update.hpp"
#include "server/remote/iceberg/rest/create_table_request.hpp"
#include "server/remote/iceberg/transaction/metadata.hpp"

namespace duckdb {

struct IcebergTable;
struct IcebergCreateTableRequest;

struct IcebergTransactionData {
public:
	IcebergTransactionData(ClientContext &context, IcebergTransaction &transaction, const IcebergTable &table_info);

public:
	bool SupportsAppendRetry() const;
	bool RetryStateMatches(const IcebergTable &table_info) const;
	//! Whether this transaction stages a DELETE snapshot; gates the commit-retry safety check.
	bool ContainsDelete() const;
	bool IsFileInvalidated(const IcebergFileIdentity &file) const;

	void AddSnapshot(IcebergSnapshotOperationType operation, std::vector<IcebergManifestEntry> &&data_files,
	                 IcebergManifestDeletes &&altered_manifests);
	void AddDeleteSnapshot(partitioned_manifest_entry_map_t &&delete_files, IcebergManifestDeletes &&altered_manifests);
	void AddUpdateSnapshot(partitioned_manifest_entry_map_t &&delete_files, std::vector<IcebergManifestEntry> &&data_files,
	                       IcebergManifestDeletes &&altered_manifests);
	// add a schema update for a table
	void TableAddSchema(int32_t schema_id);
	void TableSetCurrentSchema(int32_t schema_id);
	void TableAddAssertCreate();
	void TableAddAssertCurrentSchemaId();
	void TableAddAssertLastAssignedPartitionId();
	void TableAssignUUID();
	void TableAddUpradeFormatVersion();
	void TableAddPartitionSpec();
	void TableAddSortOrder();
	void TableSetDefaultSortOrder();
	void TableSetDefaultSpec();
	void TableSetProperties(const case_insensitive_map_t<std::string> &properties);
	void TableRemoveProperties(const std::vector<std::string> &properties);
	void TableSetLocation();
	//! Roll main back to an ancestor snapshot (Spark rollback_to_snapshot semantics).
	void TableRollbackToSnapshot(int64_t snapshot_id);

private:
	void CacheExistingManifestList(absl::MutexLock &guard, const IcebergTableMetadata &metadata);
	//! Retains one pending delete manifest per partition spec present in 'delete_files'.
	void AddPendingDeleteManifests(IcebergAddSnapshot &add_snapshot, partitioned_manifest_entry_map_t &&delete_files);
	void AddSnapshotUpdate(std::unique_ptr<IcebergAddSnapshot> add_snapshot, IcebergManifestDeletes &&altered_manifests);

public:
	std::string initial_table_uuid;
	int32_t initial_schema_id;
	int32_t initial_default_spec_id = 0;
	optional_idx initial_default_sort_order_id;

	ClientContext &context;
	IcebergTransaction &transaction;
	const IcebergTable &table_info;
	//! Transaction-wide invalidated file paths, tagged with the alter that first invalidated them
	IcebergManifestDeletes manifest_deletes;
	//! schema updates etc.
	std::vector<std::unique_ptr<IcebergTableUpdate>> updates;
	std::vector<std::unique_ptr<IcebergTableRequirement>> requirements;
	//! Cached manifest list from the source snapshot
	std::vector<IcebergManifestListEntry> existing_manifest_list;

	//! Every insert/update/delete creates an alter of the table data
	std::vector<std::reference_wrapper<IcebergAddSnapshot>> alters;
	//! Snapshot this transaction is based on (the tip when the manifest list was first cached).
	//! Drives the delete commit-retry safety check.
	std::optional<int64_t> base_snapshot_id;
	//! Starting identities for read-your-writes, captured with the base manifest list.
	//! Commit attempts allocate their identities independently.
	sequence_number_t scan_sequence_number = 0;
	int64_t scan_first_row_id = 0;

	//! If we perform an update that relies on the current schema id staying unchanged
	bool assert_schema_id = false;
	//! Whether this transaction explicitly requires the table to be newly created.
	bool has_assert_create = false;
	absl::Mutex lock;
};

} // namespace duckdb
