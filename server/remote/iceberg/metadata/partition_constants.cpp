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

#include <absl/algorithm/container.h>

#include "iresearch/utils/containers/flat_hash_map.hpp"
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

irs::containers::FlatHashMap<int32_t, Value> IcebergPartitionConstants::Resolve(
  int32_t spec_id, std::span<const IcebergPartitionInfo> partition_values,
  const IcebergTableMetadata& metadata, const IcebergTableSchema& schema) {
  auto spec = metadata.partition_specs.find(spec_id);
  if (spec == metadata.partition_specs.end()) {
    throw InvalidConfigurationException(
      "'partition_spec_id' %d doesn't exist in the metadata", spec_id);
  }
  irs::containers::FlatHashMap<int32_t, Value> constants;
  for (const auto& field : spec->second.fields) {
    const auto source_id = static_cast<int32_t>(field.source_id);
    if (field.transform != IcebergTransformType::IDENTITY ||
        constants.contains(source_id)) {
      continue;
    }
    const auto type = GetType(source_id, schema, metadata.GetSchemas());
    const auto partition =
      absl::c_find_if(partition_values, [&](const IcebergPartitionInfo& info) {
        return info.field_id == field.partition_field_id;
      });
    if (type && partition != partition_values.end()) {
      constants.emplace(source_id, partition->value.IsNull()
                                     ? Value(*type)
                                     : IcebergValue::TransformPartitionValue(
                                         partition->value, *type));
    }
  }
  return constants;
}

}  // namespace duckdb
