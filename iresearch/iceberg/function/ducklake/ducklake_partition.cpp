#include "iresearch/iceberg/function/ducklake/ducklake_partition.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/iceberg/function/ducklake/ducklake_utils.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

namespace iceberg {

namespace ducklake {

DuckLakePartition::DuckLakePartition(const IcebergPartitionSpec &partition) {
	irs::containers::ReserveMore(columns, partition.fields.size());
	for (auto &field : partition.fields) {
		columns.push_back(DuckLakePartitionColumn(field));
	}
}

std::string DuckLakePartition::FinalizeEntry(int64_t table_id, DuckLakeMetadataSerializer &serializer,
                                        const std::map<timestamp_t, DuckLakeSnapshot> &snapshots) {
	auto partition_id = serializer.partition_id++;
	this->partition_id = partition_id;
	auto snapshot_ids = DuckLakeUtils::GetSnapshots(start_snapshot, has_end, end_snapshot, snapshots);

	return absl::StrCat("\n\t\tINSERT INTO {METADATA_CATALOG}.ducklake_partition_info VALUES(\n",
	                    "\t\t\t", partition_id, ", -- partition_id\n",
	                    "\t\t\t", table_id, ", -- table_id\n",
	                    "\t\t\t", snapshot_ids.first, ", -- begin_snapshot\n",
	                    "\t\t\t", snapshot_ids.second, " -- end_snapshot\n",
	                    "\t\t);\n\t");
}

} // namespace ducklake

} // namespace iceberg

} // namespace duckdb
