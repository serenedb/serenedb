////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/iceberg/core/metadata/partition/iceberg_partition_constants.hpp"

#include "iresearch/iceberg/core/expression/iceberg_value.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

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

irs::containers::FlatHashMap<int32_t, Value> IcebergPartitionConstants::Resolve(
  int32_t spec_id, std::span<const IcebergPartitionInfo> partition_values,
  const IcebergTableMetadata& metadata, const IcebergTableSchema& schema) {
  auto spec = metadata.partition_specs.find(spec_id);
  if (spec == metadata.partition_specs.end()) {
    throw InvalidConfigurationException(
      "'partition_spec_id' %d doesn't exist in the metadata", spec_id);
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
    for (auto& partition : partition_values) {
      if (partition.field_id == field.partition_field_id) {
        constants.emplace(item.first, partition.value.IsNull()
                                        ? Value(*type)
                                        : IcebergValue::TransformPartitionValue(
                                            partition.value, *type));
        break;
      }
    }
  }
  return constants;
}

}  // namespace duckdb
