#pragma once

#include <vector>
#include <string>
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/value.hpp"
#include <optional>

#include "iresearch/iceberg/catalog/rest/api/iceberg_table_update.hpp"
#include "iresearch/iceberg/core/metadata/manifest/iceberg_manifest.hpp"
#include "iresearch/iceberg/core/metadata/manifest/iceberg_manifest_list.hpp"
#include "iresearch/iceberg/core/metadata/manifest/iceberg_pending_manifest.hpp"
#include "iresearch/iceberg/core/metadata/snapshot/iceberg_snapshot.hpp"
#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction_metadata.hpp"

namespace duckdb {

struct IcebergTable;
struct IcebergManifestList;

struct IcebergAddSnapshot : public IcebergTableUpdate {
	static constexpr const IcebergTableUpdateType TYPE = IcebergTableUpdateType::ADD_SNAPSHOT;

public:
	IcebergAddSnapshot(const IcebergTable &table_info,
	                   IcebergSnapshotOperationType operation = IcebergSnapshotOperationType::OVERWRITE);

public:
	bool IsRetryable() const override;
	void ConstructManifestList(IcebergManifestList &manifest_list, CopyFunction &avro_copy, DatabaseInstance &db,
	                           IcebergCommitState &commit_state, IcebergSnapshotMetrics &snapshot_metrics) const;
	void CreateUpdate(DatabaseInstance &db, ClientContext &context, IcebergCommitState &commit_state) const override;
	const std::vector<IcebergPendingManifest> &GetPendingManifests() const;
	void AddPendingManifest(IcebergPendingManifest manifest);
	void SetManifestDeletes(VersionedIcebergManifestDeletes manifest_deletes);
	IcebergSnapshotOperationType GetOperation() const {
		return operation;
	}

private:
	std::vector<IcebergPendingManifest> pending_manifests;
	std::optional<VersionedIcebergManifestDeletes> manifest_deletes;
	int32_t schema_id;
	IcebergSnapshotOperationType operation;
};

} // namespace duckdb
