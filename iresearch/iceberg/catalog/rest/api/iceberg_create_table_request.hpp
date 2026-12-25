#pragma once

#include <vector>
#include <string>
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/value.hpp"

#include "iresearch/iceberg/catalog/rest/api/catalog_utils.hpp"
#include "iresearch/iceberg/catalog/rest/api/iceberg_table_update.hpp"
#include "iresearch/iceberg/core/metadata/manifest/iceberg_manifest.hpp"
#include "iresearch/iceberg/core/metadata/partition/iceberg_partition_spec.hpp"
#include "iresearch/iceberg/core/metadata/schema/iceberg_table_schema.hpp"
#include "iresearch/iceberg/core/metadata/sort/iceberg_sort_order.hpp"
#include "iresearch/iceberg/core/metadata/manifest/iceberg_manifest_list.hpp"
#include "iresearch/iceberg/core/metadata/snapshot/iceberg_snapshot.hpp"
#include "iresearch/iceberg/common/iceberg_default.hpp"

namespace duckdb {

struct IcebergCreateTableRequest {
	IcebergCreateTableRequest(std::string name, std::shared_ptr<IcebergTableSchema> schema, IcebergPartitionSpec partition_spec,
	                          IcebergSortOrder sort_order, idx_t iceberg_version,
	                          case_insensitive_map_t<std::string> table_properties, std::string location);

public:
	static std::unique_ptr<IcebergColumnDefinition>
	CreateIcebergColumn(const ColumnDefinition &coldef, IcebergDefaultBinder &default_binder, bool is_required,
	                    const std::function<idx_t(void)> &next_field_id, idx_t iceberg_version);

	static std::shared_ptr<IcebergTableSchema>
	CreateIcebergSchema(ClientContext &context, const IcebergTableMetadata &table_metadata, const ColumnList &columns,
	                    optional_ptr<const std::vector<std::unique_ptr<Constraint>>> constraints, int32_t &last_column_id);
	std::string CreateTableToJSON(bool stage_create) const;
	static void PopulateSchema(JSONWriter &writer, JSONMutableValue schema_json, const IcebergTableSchema &schema);

private:
	std::string name;
	std::shared_ptr<IcebergTableSchema> schema;
	IcebergPartitionSpec partition_spec;
	IcebergSortOrder sort_order;
	idx_t iceberg_version;
	case_insensitive_map_t<std::string> table_properties;
	std::string location;
};

} // namespace duckdb
