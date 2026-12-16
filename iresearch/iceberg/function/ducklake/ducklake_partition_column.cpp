#include "iresearch/iceberg/function/ducklake/ducklake_partition_column.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

namespace iceberg {

namespace ducklake {

DuckLakePartitionColumn::DuckLakePartitionColumn(const IcebergPartitionSpecField &field) {
	switch (field.transform.Type()) {
	case IcebergTransformType::IDENTITY:
	case IcebergTransformType::YEAR:
	case IcebergTransformType::MONTH:
	case IcebergTransformType::DAY:
	case IcebergTransformType::HOUR: {
		transform = field.transform.RawType();
		break;
	}
	case IcebergTransformType::BUCKET:
	case IcebergTransformType::TRUNCATE:
	case IcebergTransformType::VOID:
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("This type of transform (", field.transform.RawType(),
		                        ") can not be translated to DuckLake"));
	};
	column_id = field.source_id;
	partition_field_id = field.partition_field_id;
}

std::string DuckLakePartitionColumn::FinalizeEntry(int64_t table_id, int64_t partition_id, int64_t partition_key_index) {
	return absl::StrCat("\n\t\tINSERT INTO {METADATA_CATALOG}.ducklake_partition_column VALUES(\n",
	                    "\t\t\t", partition_id, ", -- partition_id\n",
	                    "\t\t\t", table_id, ", -- table_id\n",
	                    "\t\t\t", partition_key_index, ", -- partition_key_index\n",
	                    "\t\t\t", column_id, ", -- column_id\n",
	                    "\t\t\t'", transform, "' -- transform\n",
	                    "\t\t);\n\t");
}

} // namespace ducklake

} // namespace iceberg

} // namespace duckdb
