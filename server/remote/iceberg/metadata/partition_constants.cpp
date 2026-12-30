////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "server/remote/iceberg/metadata/partition_constants.hpp"

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/remote/iceberg/expression/value.hpp"

namespace duckdb {

optional_ptr<const LogicalType> IcebergPartitionConstants::GetType(
  int32_t field_id, const IcebergTableSchema& schema,
  const IcebergTableMetadataSchemas& schemas) {
  auto column = schema.TryGetColumnByFieldId(field_id);
  if (column) {
    return column->type;
  }
  // A dropped source can have several historical types. Iceberg promotions
  // widen types, so use the widest historical version to read partitions from
  // all schemas without narrowing values.
  optional_ptr<const LogicalType> source_type;
  schemas.ForEachSchema([&](const IcebergTableSchema& historical_schema) {
    auto historical_column = historical_schema.TryGetColumnByFieldId(field_id);
    if (!historical_column) {
      return;
    }
    auto& historical_type = historical_column->type;
    if (!source_type) {
      source_type = historical_type;
      return;
    }
    LogicalType widest_type;
    if (LogicalType::DefaultTryGetMaxLogicalType(*source_type, historical_type,
                                                 widest_type) &&
        widest_type == historical_type) {
      source_type = historical_type;
    }
  });
  return source_type;
}

const LogicalType& IcebergPartitionConstants::GetSourceType(
  const IcebergPartitionSpecField& field, const IcebergTableSchema& schema,
  const IcebergTableMetadata& metadata) {
  const auto type = GetType(field.source_id, schema, metadata.GetSchemas());
  if (!type) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
      ERR_MSG("Partition ", field.GetPartitionSpecFieldName(),
              " with field_id ", field.partition_field_id, " with source_id ",
              field.source_id, " not found in any table schema"));
  }
  return *type;
}

irs::containers::FlatHashMap<int32_t, Value> IcebergPartitionConstants::Resolve(
  int32_t spec_id, std::span<const IcebergPartitionInfo> partition_values,
  const IcebergTableMetadata& metadata, const IcebergTableSchema& schema) {
  auto spec = metadata.partition_specs.find(spec_id);
  if (spec == metadata.partition_specs.end()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                    ERR_MSG("'partition_spec_id' ", spec_id,
                            " doesn't exist in the metadata"));
  }
  irs::containers::FlatHashMap<int32_t, idx_t> field_indexes;
  for (idx_t i = 0; i < spec->second.fields.size(); i++) {
    field_indexes[spec->second.fields[i].source_id] = i;
  }
  irs::containers::FlatHashMap<int32_t, Value> constants;
  for (auto& item : field_indexes) {
    auto& field = spec->second.fields[item.second];
    if (field.transform != IcebergTransformType::IDENTITY) {
      continue;
    }
    auto type = GetType(item.first, schema, metadata.GetSchemas());
    if (!type) {
      continue;
    }
    if (const auto* value =
          FindPartitionValue(partition_values, field.partition_field_id)) {
      constants.emplace(
        item.first, value->IsNull()
                      ? Value(*type)
                      : IcebergValue::TransformPartitionValue(*value, *type));
    }
  }
  return constants;
}

}  // namespace duckdb
