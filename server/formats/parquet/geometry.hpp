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

#include <absl/synchronization/mutex.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "iresearch/types/geometry_type.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/statistics/geometry.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "parquet_types.h"
#include "server/formats/parquet/column_reader.hpp"
#include "server/formats/parquet/column_schema.hpp"

namespace duckdb {

class ClientContext;

struct GeometryColumnReader {
  static std::unique_ptr<ColumnReader> Create(
    ClientContext& context, const ParquetColumnSchema& schema,
    std::unique_ptr<ColumnReader> stored);
};

enum class GeoParquetVersion : uint8_t {
  // Write GeoParquet 1.0 metadata
  // GeoParquet 1.0 has the widest support among readers and writers
  V1,

  // Write GeoParquet 2.0 metadata, which describes columns of Parquet's own
  // geometry types
  V2,

  // Write GeoParquet 1.0 metadata, with native Parquet geometry types
  // This is a bit of a hold-over option for compatibility with systems that
  // reject GeoParquet 2.0 metadata, but can read Parquet native geometry types
  // as they simply ignore the extra
  // logical type. DuckDB v1.4.0 falls into this category.
  BOTH,

  // Do not write GeoParquet metadata
  // This option suppresses GeoParquet metadata; however, spatial types will be
  // written as
  // Parquet native Geometry/Geography.
  NONE,
};

struct GeoParquetColumn {
  GeometryType encoding = GeometryType::INVALID;
  GeometryModel model = GeometryModel::PLANE;
  std::string crs;
  std::string box_column;
};

class GeoParquetFileMetadata {
 public:
  static std::unique_ptr<GeoParquetFileMetadata> TryRead(
    const duckdb_parquet::FileMetaData& file);

  static bool IsConversionEnabled(const ClientContext& context);

  const GeoParquetColumn* Find(std::string_view name) const;

  idx_t MemoryUsage() const noexcept {
    return sizeof(*this) + _columns.size() * sizeof(GeoParquetColumn);
  }

 private:
  irs::containers::FlatHashMap<std::string, GeoParquetColumn> _columns;
};

class GeoParquetMetadataWriter {
 public:
  explicit GeoParquetMetadataWriter(GeoParquetVersion version) noexcept
    : _version{version} {}

  void AddColumn(const std::string& name, const LogicalType& type);

  void AddStats(std::string_view name, const GeometryStatsData& stats);

  std::string Write() const;

 private:
  struct Column {
    size_t position = 0;
    GeometryModel model = GeometryModel::PLANE;
    std::optional<std::string> crs;
    GeometryStatsData stats;
  };

  mutable absl::Mutex _lock;
  irs::containers::NodeHashMap<std::string, Column> _columns;
  GeoParquetVersion _version;
};

}  // namespace duckdb
