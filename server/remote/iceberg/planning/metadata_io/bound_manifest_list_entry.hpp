#pragma once

#include "server/remote/iceberg/metadata/manifest_list.hpp"

namespace duckdb {

struct BoundIcebergManifestEntry;

struct BoundIcebergManifestListEntry {
public:
	BoundIcebergManifestListEntry(idx_t index, const IcebergManifestListEntry &entry);

public:
	BoundIcebergManifestEntry BindEntry(const IcebergManifestEntry &entry) const;

public:
	const IcebergManifestListEntry &entry;

private:
	const idx_t index;
	mutable std::optional<idx_t> next_row_id;
};

} // namespace duckdb
