#pragma once

#include <vector>
#include <string>
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include <optional>

#include "server/remote/iceberg/rest/metadata_update.hpp"
#include "server/remote/iceberg/metadata/manifest.hpp"
#include "server/remote/iceberg/metadata/manifest_list.hpp"
#include "server/remote/iceberg/metadata/pending_manifest.hpp"
#include "server/remote/iceberg/metadata/snapshot.hpp"
#include "server/remote/iceberg/transaction/metadata.hpp"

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
