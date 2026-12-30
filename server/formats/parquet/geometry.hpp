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
#include <stdint.h>

#include <memory>
#include <string>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/statistics/geometry.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "parquet_types.h"
#include "server/formats/parquet/column_writer.hpp"

namespace duckdb_parquet {

struct FileMetaData;

}  // namespace duckdb_parquet
namespace duckdb {

struct ParquetColumnSchema;
class ParquetReader;
class ParquetWriter;
class ColumnReader;
class ClientContext;

struct GeometryColumnReader {
  static std::unique_ptr<ColumnReader> Create(const ParquetReader& reader,
                                              const ParquetColumnSchema& schema,
                                              ClientContext& context);
};

enum class GeoParquetColumnEncoding : uint8_t {
  WKB = 1,
  POINT,
  LINESTRING,
  POLYGON,
  MULTIPOINT,
  MULTILINESTRING,
  MULTIPOLYGON,
};

enum class GeoParquetVersion : uint8_t {
  // Write GeoParquet 1.0 metadata
  // GeoParquet 1.0 has the widest support among readers and writers
  V1,

  // Write GeoParquet 2.0
  // The GeoParquet 2.0 options is identical to GeoParquet 1.0 except the
  // underlying storage
  // of spatial columns is Parquet native geometry, where the Parquet writer
  // will include
  // native statistics according to the underlying Parquet options. Compared to
  // 'BOTH', this will
  // actually write the metadata as containing GeoParquet version 2.0.0
  // However, V2 isnt standardized yet, so this option is still a bit
  // experimental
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

struct GeoParquetColumnMetadata {
  // The encoding of the geometry column
  GeoParquetColumnEncoding geometry_encoding;

  // The statistics of the geometry column
  GeometryStatsData stats;

  // The crs of the geometry column (if any) in PROJJSON format
  std::string projjson;

  // Used to track the "primary" geometry column (if any)
  idx_t insertion_index = 0;

  GeoParquetColumnMetadata() {
    geometry_encoding = GeoParquetColumnEncoding::WKB;
    stats.SetEmpty();
  }
};

class GeoParquetFileMetadata {
 public:
  explicit GeoParquetFileMetadata(GeoParquetVersion geo_parquet_version)
    : version(geo_parquet_version) {}
  void AddGeoParquetStats(const std::string& column_name,
                          const LogicalType& type,
                          const GeometryStatsData& stats,
                          GeoParquetVersion version);
  bool MetadataEntry(ParquetWriter& parquet_writer,
                     duckdb_parquet::KeyValue& kv);

  // Try to read GeoParquet metadata. Returns nullptr if not found, invalid or
  // the required spatial extension is not available.
  static std::unique_ptr<GeoParquetFileMetadata> TryRead(
    const duckdb_parquet::FileMetaData& file_meta_data, ClientContext& context);
  const irs::containers::NodeHashMap<std::string, GeoParquetColumnMetadata>&
  GetColumnMeta() const {
    return geometry_columns;
  }
  optional_ptr<const GeoParquetColumnMetadata> GetColumnMeta(
    std::string_view column_name) const;

  bool IsGeometryColumn(std::string_view column_name) const {
    return geometry_columns.find(column_name) != geometry_columns.end();
  }

  static bool IsGeoParquetConversionEnabled(const ClientContext& context);

 private:
  absl::Mutex write_lock;
  irs::containers::NodeHashMap<std::string, GeoParquetColumnMetadata>
    geometry_columns;
  GeoParquetVersion version;
};

}  // namespace duckdb
