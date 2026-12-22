#pragma once

#include <vector>
#include <string>
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"

#include "server/remote/iceberg/rest/catalog_utils.hpp"
#include "server/remote/iceberg/rest/metadata_update.hpp"
#include "server/remote/iceberg/metadata/manifest.hpp"
#include "server/remote/iceberg/metadata/partition_spec.hpp"
#include "server/remote/iceberg/metadata/table_schema.hpp"
#include "server/remote/iceberg/metadata/sort_order.hpp"
#include "server/remote/iceberg/metadata/manifest_list.hpp"
#include "server/remote/iceberg/metadata/snapshot.hpp"
#include "server/remote/iceberg/default.hpp"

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
