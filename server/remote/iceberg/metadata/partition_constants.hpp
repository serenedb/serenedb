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

#pragma once

#include <span>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "server/remote/iceberg/metadata/manifest.hpp"

namespace duckdb {

//! Resolves identity-partition fallback values independently of planning or
//! reading.
struct IcebergPartitionConstants {
  //! Use the selected schema's type when present, otherwise the widest
  //! historical source type so dropped columns' partition values are not
  //! narrowed after promotion.
  static optional_ptr<const LogicalType> GetType(
    int32_t field_id, const IcebergTableSchema& schema,
    const IcebergTableMetadataSchemas& schemas);

  static const LogicalType& GetSourceType(
    const IcebergPartitionSpecField& field, const IcebergTableSchema& schema,
    const IcebergTableMetadata& metadata);

  //! The last spec field for a source wins, including non-identity transforms.
  static irs::containers::FlatHashMap<int32_t, Value> Resolve(
    int32_t spec_id, std::span<const IcebergPartitionInfo> partition_values,
    const IcebergTableMetadata& metadata, const IcebergTableSchema& schema);
};

}  // namespace duckdb
