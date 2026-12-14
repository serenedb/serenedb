#include "iresearch/iceberg/function/ducklake/ducklake_schema.hpp"
#include "iresearch/common/types/uuid.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

namespace iceberg {

namespace ducklake {

DuckLakeSchema::DuckLakeSchema(const std::string &schema_name) : schema_name(schema_name) {
	//! FIXME: this is generated for now (Iceberg doesn't have "namespace" uuids)
	schema_uuid = UUID::ToString(UUID::GenerateRandomUUID());
}

std::string DuckLakeSchema::FinalizeEntry(const std::map<timestamp_t, DuckLakeSnapshot> &snapshots) {
	auto &snapshot = snapshots.at(start_snapshot);
	int64_t schema_id = snapshot.base_catalog_id + catalog_id_offset;
	this->schema_id = schema_id;

	int64_t begin_snapshot = snapshot.snapshot_id.GetIndex();
	return absl::StrCat("\n\t\tINSERT INTO {METADATA_CATALOG}.ducklake_schema VALUES (\n",
	                    "\t\t\t", schema_id, ", -- schema_id\n",
	                    "\t\t\t'", schema_uuid, "', -- schema_uuid\n",
	                    "\t\t\t", begin_snapshot, ", -- begin_snapshot\n",
	                    "\t\t\tNULL, -- end_snapshot\n",
	                    "\t\t\t'", schema_name, "', -- schema_name\n",
	                    "\t\t\t'', -- path\n",
	                    "\t\t\tfalse -- path_is_relative\n",
	                    "\t\t);\n\t");
}

void DuckLakeSchema::AssignEarliestSnapshot(irs::containers::NodeHashMap<std::string, DuckLakeTable> &all_tables,
                                            std::map<timestamp_t, DuckLakeSnapshot> &snapshots) {
	D_ASSERT(!tables.empty());
	timestamp_t snapshot_time;
	for (idx_t i = 0; i < tables.size(); i++) {
		auto &table = all_tables.at(tables[i]);
		auto &table_snapshot = table.all_columns.front().start_snapshot;
		if (!i || snapshot_time > table_snapshot) {
			snapshot_time = table_snapshot;
		}
	}
	start_snapshot = snapshot_time;
	auto &snapshot = snapshots.at(snapshot_time);
	catalog_id_offset = snapshot.AddSchema(schema_name);
}

} // namespace ducklake

} // namespace iceberg

} // namespace duckdb
