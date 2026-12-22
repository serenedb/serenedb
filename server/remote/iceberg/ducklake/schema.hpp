#pragma once

#include "iresearch/utils/constants.hpp"
#include "server/remote/iceberg/ducklake/table.hpp"
#include "server/remote/iceberg/ducklake/snapshot.hpp"

namespace duckdb {

namespace iceberg {

namespace ducklake {

struct DuckLakeSchema {
public:
	DuckLakeSchema(const std::string &schema_name);

public:
	std::string FinalizeEntry(const std::map<timestamp_t, DuckLakeSnapshot> &snapshots);
	void AssignEarliestSnapshot(irs::containers::NodeHashMap<std::string, DuckLakeTable> &all_tables,
	                            std::map<timestamp_t, DuckLakeSnapshot> &snapshots);

public:
	std::string schema_name;
	std::string schema_uuid;

	//! The schema id is assigned after we've processed all tables
	optional_idx schema_id;
	idx_t catalog_id_offset = DConstants::INVALID_INDEX;

	timestamp_t start_snapshot;
	//! List of table uuids that belong to this schema
	std::vector<std::string> tables;
};

} // namespace ducklake

} // namespace iceberg

} // namespace duckdb
