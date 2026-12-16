#include "iresearch/iceberg/function/ducklake/ducklake_column.hpp"
#include "iresearch/iceberg/function/ducklake/ducklake_utils.hpp"
#include "iresearch/common/string.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

namespace iceberg {

namespace ducklake {

DuckLakeColumn::DuckLakeColumn(const IcebergColumnDefinition &column, idx_t order,
                               optional_ptr<const IcebergColumnDefinition> parent) {
	column_id = column.id;
	if (parent) {
		parent_column = parent->id;
	}
	column_order = order;
	column_name = column.name;
	column_type = DuckLakeUtils::ToDuckLakeColumnType(column.type);
	initial_default = column.initial_default ? *column.initial_default : Value(column.type);
	if (column.write_default) {
		default_value = *column.write_default;
	} else if (column.initial_default) {
		default_value = *column.initial_default;
	} else {
		default_value = Value(column.type);
	}
	nulls_allowed = !column.required;
}

bool DuckLakeColumn::IsNested() const {
	return (column_type == "struct" || column_type == "map" || column_type == "list");
}

bool DuckLakeColumn::operator==(const DuckLakeColumn &other) {
	if (column_id != other.column_id) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Comparison between two columns that don't share the same id is not defined"));
	}
	if (column_id != other.column_order) {
		return false;
	}
	if (column_name != other.column_name) {
		return false;
	}
	if (column_type != other.column_type) {
		return false;
	}
	if (nulls_allowed != other.nulls_allowed) {
		return false;
	}
	if (default_value != other.default_value) {
		return false;
	}
	if (initial_default != other.initial_default) {
		return false;
	}
	if (default_value != other.default_value) {
		return false;
	}
	return true;
}

bool DuckLakeColumn::operator!=(const DuckLakeColumn &other) {
	return !(*this == other);
}

string DuckLakeColumn::FinalizeEntry(int64_t table_id, const map<timestamp_t, DuckLakeSnapshot> &snapshots) {
	auto snapshot_ids = DuckLakeUtils::GetSnapshots(start_snapshot, has_end, end_snapshot, snapshots);
	const bool initial_null = initial_default.IsNull();
	const bool default_null = default_value.IsNull();
	return absl::StrCat(
	    "\n\t\tINSERT INTO {METADATA_CATALOG}.ducklake_column VALUES\n\t\t\t(\n",
	    "\t\t\t\t", column_id, ", -- column_id\n",
	    "\t\t\t\t", snapshot_ids.first, ", -- begin_snapshot\n",
	    "\t\t\t\t", snapshot_ids.second, ", -- end_snapshot\n",
	    "\t\t\t\t", table_id, ", -- table_id\n",
	    "\t\t\t\t", column_order, ", -- column_order\n",
	    "\t\t\t\t'", column_name, "', -- column_name\n",
	    "\t\t\t\t'", column_type, "', -- column_type\n",
	    "\t\t\t\t", initial_null ? "NULL" : "'", initial_null ? string() : initial_default.ToString(),
	    initial_null ? "" : "'", ", -- initial_default\n",
	    "\t\t\t\t", default_null ? "NULL" : "'", default_null ? string() : default_value.ToString(),
	    default_null ? "" : "'", ", -- default_value\n",
	    "\t\t\t\t", nulls_allowed ? "true" : "false", ", -- nulls_allowed\n",
	    "\t\t\t\t", parent_column.IsValid() ? absl::StrCat(parent_column.GetIndex()) : "NULL",
	    ", -- parent_column\n",
	    "\t\t\t\t'literal', -- default_value_type\n",
	    "\t\t\t\t'duckdb' -- default_value_dialect\n",
	    "\t\t\t);\n\t");
}

} // namespace ducklake

} // namespace iceberg

} // namespace duckdb
