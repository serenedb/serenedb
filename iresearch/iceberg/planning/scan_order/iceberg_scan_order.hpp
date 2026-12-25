#pragma once

#include "iresearch/iceberg/planning/metadata_io/manifest/bound_iceberg_manifest_entry.hpp"

namespace duckdb {

class IcebergTableSchema;
struct RowGroupOrderOptions;

class IcebergScanOrder {
public:
	IcebergScanOrder();
	~IcebergScanOrder();

	void Set(std::unique_ptr<RowGroupOrderOptions> options);
	std::unique_ptr<RowGroupOrderOptions> CopyOptions() const;
	optional_ptr<const RowGroupOrderOptions> GetOptions() const;
	bool IsPending() const;

	void Apply(ClientContext &context, const IcebergTableSchema &schema, bool has_matching_delete_manifests,
	           std::vector<BoundIcebergManifestEntry> &manifest_entries);

private:
	std::unique_ptr<RowGroupOrderOptions> options;
	bool applied = false;
};

} // namespace duckdb
