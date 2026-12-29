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

#include "server/formats/parquet/metadata.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_join.h>
#include <absl/synchronization/mutex.h>
#include <stdint.h>

#include <memory>
#include <optional>
#include <span>
#include <sstream>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/io/cache/caching_file_system.hpp"
#include "iresearch/io/files/file_list.hpp"
#include "iresearch/io/files/glob_options.hpp"
#include "iresearch/io/files/open_file_info.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/types/expression_type.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/statistics/geometry.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/size.hpp"
#include "iresearch/vector/struct.hpp"
#include "iresearch/vector/type.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/vector.hpp"
#include "parquet_types.h"
#include "server/execution/partition_info.hpp"
#include "server/formats/multi_file/data.hpp"
#include "server/formats/multi_file/reader.hpp"
#include "server/formats/parquet/column_schema.hpp"
#include "server/formats/parquet/file_metadata_cache.hpp"
#include "server/formats/parquet/reader.hpp"
#include "server/formats/parquet/statistics.hpp"
#include "server/formats/parquet/thrift/tools.hpp"
#include "server/function/function.hpp"
#include "server/function/table_function.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace duckdb {

class ClientContext;
class ExecutionContext;
enum class GeometryType : uint8_t;
enum class VertexType : uint8_t;

struct ParquetMetaDataBindData : public TableFunctionData {
  bool SupportStatementCache() const override { return false; }

  std::shared_ptr<MultiFileList> file_list;
};

struct ParquetBloomProbeBindData : public ParquetMetaDataBindData {
  std::string probe_column_name;
  Value probe_constant;
};

struct ParquetMetadataGlobalState : public GlobalTableFunctionState {
  ParquetMetadataGlobalState(std::shared_ptr<MultiFileList> files_p,
                             ClientContext& context)
    : files(std::move(files_p)) {
    files->InitializeScan(scan_data);
    if (files->GetExpandResult() == FileExpandResult::MULTIPLE_FILES) {
      max_threads = TaskScheduler::QueryThreads(context);
    }
  }

  idx_t MaxThreads() const override { return max_threads; }

  std::optional<idx_t> NextFile(OpenFileInfo& result) {
    absl::MutexLock guard(lock);
    if (!files->Scan(scan_data, result)) {
      return std::nullopt;
    }
    return current_file++;
  }

  double GetProgress() const {
    // Not the most accurate, instantly assumes all files are done and equal
    absl::MutexLock guard(lock);
    return static_cast<double>(scan_data.current_file_idx) /
           static_cast<double>(files->GetTotalFileCount());
  }

  std::shared_ptr<MultiFileList> files;
  MultiFileListScanData scan_data;
  idx_t max_threads = 1;
  mutable absl::Mutex lock;
  idx_t current_file = 0;
};

template<typename ROW>
struct ParquetMetadataColumn {
  const char* name;
  LogicalType type;
  Value (*value)(const ROW& row);
};

template<typename T>
static std::string PrintThrift(const T& entry) {
  std::ostringstream ss;
  ThriftPrint(ss, entry);
  return std::move(ss).str();
}

static Value BigintIf(bool is_set, int64_t value) {
  return is_set ? Value::BIGINT(value) : Value();
}

static Value BooleanIf(bool is_set, bool value) {
  return is_set ? Value::BOOLEAN(value) : Value();
}

static Value StringIf(bool is_set, std::string_view value) {
  return is_set ? Value(value) : Value();
}

static Value CountValue(idx_t count) {
  return Value::BIGINT(UnsafeNumericCast<int64_t>(count));
}

//===--------------------------------------------------------------------===//
// Row Group Meta Data
//===--------------------------------------------------------------------===//

static Value ConvertParquetGeoStatsBBOX(
  const duckdb_parquet::GeospatialStatistics& stats) {
  static const LogicalType type = [] {
    child_list_t<LogicalType> fields;
    for (const auto* name :
         {"xmin", "xmax", "ymin", "ymax", "zmin", "zmax", "mmin", "mmax"}) {
      fields.emplace_back(name, LogicalType::DOUBLE);
    }
    return LogicalType::STRUCT(std::move(fields));
  }();
  if (!stats.__isset.bbox) {
    return Value(type);
  }
  const auto& box = stats.bbox;
  const auto optional = [](bool is_set, double value) {
    return is_set ? Value::DOUBLE(value) : Value(LogicalTypeId::DOUBLE);
  };
  return Value::STRUCT(
    type,
    {Value::DOUBLE(box.xmin), Value::DOUBLE(box.xmax), Value::DOUBLE(box.ymin),
     Value::DOUBLE(box.ymax), optional(box.__isset.zmin, box.zmin),
     optional(box.__isset.zmax, box.zmax), optional(box.__isset.mmin, box.mmin),
     optional(box.__isset.mmax, box.mmax)});
}

static Value ConvertParquetEncodingStats(
  const duckdb_parquet::ColumnMetaData& col_meta) {
  static const LogicalType type = LogicalType::STRUCT({
    {"page_type", LogicalType::VARCHAR},
    {"encoding", LogicalType::VARCHAR},
    {"count", LogicalType::INTEGER},
  });
  if (!col_meta.__isset.encoding_stats) {
    return Value(LogicalType::LIST(type));
  }
  std::vector<Value> stats;
  stats.reserve(col_meta.encoding_stats.size());
  for (auto& entry : col_meta.encoding_stats) {
    stats.push_back(
      Value::STRUCT(type, {Value(duckdb_parquet::to_string(entry.page_type)),
                           Value(duckdb_parquet::to_string(entry.encoding)),
                           Value::INTEGER(entry.count)}));
  }
  return Value::LIST(type, std::move(stats));
}

static Value ConvertParquetGeoStatsTypes(
  const duckdb_parquet::GeospatialStatistics& stats) {
  if (!stats.__isset.geospatial_types) {
    return Value(LogicalType::LIST(LogicalType::VARCHAR));
  }
  GeometryTypeSet type_set = GeometryTypeSet::Empty();
  for (auto& type : stats.geospatial_types) {
    const auto geom_type = (type % 1000);
    const auto vert_type = (type / 1000);
    if (geom_type < 1 || geom_type > 7) {
      throw InvalidInputException(
        "Unsupported geometry type in Parquet geo metadata");
    }
    if (vert_type < 0 || vert_type > 3) {
      throw InvalidInputException(
        "Unsupported geometry vertex type in Parquet geo metadata");
    }
    type_set.Add(static_cast<GeometryType>(geom_type),
                 static_cast<VertexType>(vert_type));
  }
  std::vector<Value> types;
  types.reserve(stats.geospatial_types.size());
  for (auto& type_name : type_set.ToString(true)) {
    types.push_back(Value(type_name));
  }
  return Value::LIST(LogicalType::VARCHAR, types);
}

static Value ConvertParquetKeyValues(
  std::span<const duckdb_parquet::KeyValue> entries) {
  std::vector<Value> keys;
  std::vector<Value> values;
  keys.reserve(entries.size());
  values.reserve(entries.size());
  for (auto& entry : entries) {
    keys.push_back(Value::BLOB_RAW(entry.key));
    values.push_back(Value::BLOB_RAW(entry.value));
  }
  return Value::MAP(LogicalType::BLOB, LogicalType::BLOB, std::move(keys),
                    std::move(values));
}

class ParquetRowGroupMetadataProcessor {
 public:
  struct Row {
    ClientContext& context;
    ParquetReader& reader;
    const ParquetColumnSchema& schema;
    const duckdb_parquet::RowGroup& row_group;
    const duckdb_parquet::ColumnChunk& chunk;
    const duckdb_parquet::ColumnMetaData& meta;
    const duckdb_parquet::Statistics& stats;
    idx_t row_group_idx;
    idx_t column_idx;

    Value Statistic(bool is_set, std::string_view value) const {
      if (!is_set) {
        return Value(LogicalType::VARCHAR);
      }
      return ParquetStatisticsUtils::ConvertValue(schema.type, schema, value)
        .CastAs(context, LogicalType::VARCHAR);
    }
  };

  static std::span<const ParquetMetadataColumn<Row>> Columns() {
    static const ParquetMetadataColumn<Row> columns[] = {
      {"file_name", LogicalType::VARCHAR,
       [](const Row& row) { return Value(row.reader.file.path); }},
      {"row_group_id", LogicalType::BIGINT,
       [](const Row& row) { return CountValue(row.row_group_idx); }},
      {"row_group_num_rows", LogicalType::BIGINT,
       [](const Row& row) { return Value::BIGINT(row.row_group.num_rows); }},
      {"row_group_num_columns", LogicalType::BIGINT,
       [](const Row& row) { return CountValue(row.row_group.columns.size()); }},
      {"row_group_bytes", LogicalType::BIGINT,
       [](const Row& row) {
         return Value::BIGINT(row.row_group.total_byte_size);
       }},
      {"column_id", LogicalType::BIGINT,
       [](const Row& row) { return CountValue(row.column_idx); }},
      {"file_offset", LogicalType::BIGINT,
       [](const Row& row) {
         return BigintIf(row.row_group.__isset.file_offset,
                         row.chunk.file_offset);
       }},
      {"num_values", LogicalType::BIGINT,
       [](const Row& row) { return Value::BIGINT(row.meta.num_values); }},
      {"path_in_schema", LogicalType::VARCHAR,
       [](const Row& row) {
         return Value(absl::StrJoin(row.meta.path_in_schema, ", "));
       }},
      {"type", LogicalType::VARCHAR,
       [](const Row& row) {
         return Value(duckdb_parquet::to_string(row.meta.type));
       }},
      {"stats_min", LogicalType::VARCHAR,
       [](const Row& row) {
         return row.Statistic(row.stats.__isset.min, row.stats.min);
       }},
      {"stats_max", LogicalType::VARCHAR,
       [](const Row& row) {
         return row.Statistic(row.stats.__isset.max, row.stats.max);
       }},
      {"stats_null_count", LogicalType::BIGINT,
       [](const Row& row) {
         return BigintIf(row.stats.__isset.null_count, row.stats.null_count);
       }},
      {"stats_distinct_count", LogicalType::BIGINT,
       [](const Row& row) {
         return BigintIf(row.stats.__isset.distinct_count,
                         row.stats.distinct_count);
       }},
      {"stats_min_value", LogicalType::VARCHAR,
       [](const Row& row) {
         return row.Statistic(row.stats.__isset.min_value, row.stats.min_value);
       }},
      {"stats_max_value", LogicalType::VARCHAR,
       [](const Row& row) {
         return row.Statistic(row.stats.__isset.max_value, row.stats.max_value);
       }},
      {"compression", LogicalType::VARCHAR,
       [](const Row& row) {
         return Value(duckdb_parquet::to_string(row.meta.codec));
       }},
      {"encodings", LogicalType::VARCHAR,
       [](const Row& row) {
         return Value(absl::StrJoin(row.meta.encodings, ", ",
                                    [](std::string* out, const auto& encoding) {
                                      out->append(
                                        duckdb_parquet::to_string(encoding));
                                    }));
       }},
      {"index_page_offset", LogicalType::BIGINT,
       [](const Row& row) {
         return BigintIf(row.meta.__isset.index_page_offset,
                         row.meta.index_page_offset);
       }},
      {"dictionary_page_offset", LogicalType::BIGINT,
       [](const Row& row) {
         return BigintIf(row.meta.__isset.dictionary_page_offset,
                         row.meta.dictionary_page_offset);
       }},
      {"data_page_offset", LogicalType::BIGINT,
       [](const Row& row) { return Value::BIGINT(row.meta.data_page_offset); }},
      {"total_compressed_size", LogicalType::BIGINT,
       [](const Row& row) {
         return Value::BIGINT(row.meta.total_compressed_size);
       }},
      {"total_uncompressed_size", LogicalType::BIGINT,
       [](const Row& row) {
         return Value::BIGINT(row.meta.total_uncompressed_size);
       }},
      {"key_value_metadata",
       LogicalType::MAP(LogicalType::BLOB, LogicalType::BLOB),
       [](const Row& row) {
         return ConvertParquetKeyValues(row.meta.key_value_metadata);
       }},
      {"bloom_filter_offset", LogicalType::BIGINT,
       [](const Row& row) {
         return BigintIf(row.meta.__isset.bloom_filter_offset,
                         row.meta.bloom_filter_offset);
       }},
      {"bloom_filter_length", LogicalType::BIGINT,
       [](const Row& row) {
         return BigintIf(row.meta.__isset.bloom_filter_length,
                         row.meta.bloom_filter_length);
       }},
      {"min_is_exact", LogicalType::BOOLEAN,
       [](const Row& row) {
         return BooleanIf(row.stats.__isset.is_min_value_exact,
                          row.stats.is_min_value_exact);
       }},
      {"max_is_exact", LogicalType::BOOLEAN,
       [](const Row& row) {
         return BooleanIf(row.stats.__isset.is_max_value_exact,
                          row.stats.is_max_value_exact);
       }},
      {"row_group_compressed_bytes", LogicalType::BIGINT,
       [](const Row& row) {
         return BigintIf(row.row_group.__isset.total_compressed_size,
                         row.row_group.total_compressed_size);
       }},
      {"geo_bbox", ConvertParquetGeoStatsBBOX({}).type(),
       [](const Row& row) {
         return ConvertParquetGeoStatsBBOX(row.meta.geospatial_statistics);
       }},
      {"geo_types", LogicalType::LIST(LogicalType::VARCHAR),
       [](const Row& row) {
         return ConvertParquetGeoStatsTypes(row.meta.geospatial_statistics);
       }},
      {"encoding_stats", ConvertParquetEncodingStats({}).type(),
       [](const Row& row) { return ConvertParquetEncodingStats(row.meta); }},
      {"stats_nan_count", LogicalType::BIGINT,
       [](const Row& row) {
         return BigintIf(row.stats.__isset.nan_count, row.stats.nan_count);
       }},
    };
    return columns;
  }

  void Initialize(ClientContext& context_p, ParquetReader& reader) {
    context = &context_p;
    column_schemas.clear();
    for (auto& schema_element : reader.GetFileMetadata()->schema) {
      if (schema_element.num_children > 0) {
        continue;
      }
      ParquetColumnSchema column_schema;
      column_schema.type =
        reader.DeriveLogicalType(schema_element, column_schema);
      column_schemas.push_back(std::move(column_schema));
    }
  }

  idx_t RowCount(ParquetReader& reader) const {
    return reader.GetFileMetadata()->row_groups.size() * column_schemas.size();
  }

  Row GetRow(ParquetReader& reader, idx_t row_idx) const {
    const auto column_idx = row_idx % column_schemas.size();
    const auto row_group_idx = row_idx / column_schemas.size();
    auto& row_group = reader.GetFileMetadata()->row_groups[row_group_idx];
    if (row_group.columns.size() != column_schemas.size()) {
      throw InvalidInputException(
        "Failed to read file \"%s\": metadata is corrupt. Row group %llu has "
        "%llu columns instead of %llu",
        reader.file.path, row_group_idx, row_group.columns.size(),
        column_schemas.size());
    }
    auto& chunk = row_group.columns[column_idx];
    return {.context = *context,
            .reader = reader,
            .schema = column_schemas[column_idx],
            .row_group = row_group,
            .chunk = chunk,
            .meta = chunk.meta_data,
            .stats = chunk.meta_data.statistics,
            .row_group_idx = row_group_idx,
            .column_idx = column_idx};
  }

 private:
  ClientContext* context = nullptr;
  std::vector<ParquetColumnSchema> column_schemas;
};

//===--------------------------------------------------------------------===//
// Schema Data
//===--------------------------------------------------------------------===//

static Value ParquetLogicalTypeToString(
  const duckdb_parquet::LogicalType& type) {
  Value result;
  const auto print = [&](bool is_set, const auto& member) {
    if (is_set) {
      result = Value(PrintThrift(member));
    }
    return is_set;
  };
  const auto& set = type.__isset;
  print(set.STRING, type.STRING) || print(set.MAP, type.MAP) ||
    print(set.LIST, type.LIST) || print(set.ENUM, type.ENUM) ||
    print(set.DECIMAL, type.DECIMAL) || print(set.DATE, type.DATE) ||
    print(set.TIME, type.TIME) || print(set.TIMESTAMP, type.TIMESTAMP) ||
    print(set.INTEGER, type.INTEGER) || print(set.UNKNOWN, type.UNKNOWN) ||
    print(set.JSON, type.JSON) || print(set.BSON, type.BSON) ||
    print(set.UUID, type.UUID) || print(set.FLOAT16, type.FLOAT16) ||
    print(set.GEOMETRY, type.GEOMETRY) || print(set.GEOGRAPHY, type.GEOGRAPHY);
  return result;
}

class ParquetSchemaProcessor {
 public:
  struct Row {
    ParquetReader& reader;
    const duckdb_parquet::SchemaElement& column;
    idx_t column_idx;
  };

  static std::span<const ParquetMetadataColumn<Row>> Columns() {
    static const ParquetMetadataColumn<Row> columns[] = {
      {"file_name", LogicalType::VARCHAR,
       [](const Row& row) { return Value(row.reader.file.path); }},
      {"name", LogicalType::VARCHAR,
       [](const Row& row) { return Value(row.column.name); }},
      {"type", LogicalType::VARCHAR,
       [](const Row& row) {
         return StringIf(row.column.__isset.type,
                         duckdb_parquet::to_string(row.column.type));
       }},
      {"type_length", LogicalType::VARCHAR,
       [](const Row& row) {
         return row.column.__isset.type_length
                  ? Value::INTEGER(row.column.type_length)
                  : Value();
       }},
      {"repetition_type", LogicalType::VARCHAR,
       [](const Row& row) {
         return StringIf(row.column.__isset.repetition_type,
                         duckdb_parquet::to_string(row.column.repetition_type));
       }},
      {"num_children", LogicalType::BIGINT,
       [](const Row& row) {
         return BigintIf(row.column.__isset.num_children,
                         row.column.num_children);
       }},
      {"converted_type", LogicalType::VARCHAR,
       [](const Row& row) {
         return StringIf(row.column.__isset.converted_type,
                         duckdb_parquet::to_string(row.column.converted_type));
       }},
      {"scale", LogicalType::BIGINT,
       [](const Row& row) {
         return BigintIf(row.column.__isset.scale, row.column.scale);
       }},
      {"precision", LogicalType::BIGINT,
       [](const Row& row) {
         return BigintIf(row.column.__isset.precision, row.column.precision);
       }},
      {"field_id", LogicalType::BIGINT,
       [](const Row& row) {
         return BigintIf(row.column.__isset.field_id, row.column.field_id);
       }},
      {"logical_type", LogicalType::VARCHAR,
       [](const Row& row) {
         return row.column.__isset.logicalType
                  ? ParquetLogicalTypeToString(row.column.logicalType)
                  : Value();
       }},
      {"duckdb_type", LogicalType::VARCHAR,
       [](const Row& row) {
         ParquetColumnSchema column_schema;
         return row.column.__isset.type
                  ? Value(
                      row.reader.DeriveLogicalType(row.column, column_schema)
                        .ToString())
                  : Value();
       }},
      {"column_id", LogicalType::BIGINT,
       [](const Row& row) { return CountValue(row.column_idx); }},
    };
    return columns;
  }

  void Initialize(ClientContext&, ParquetReader&) {}

  idx_t RowCount(ParquetReader& reader) const {
    return reader.GetFileMetadata()->schema.size();
  }

  Row GetRow(ParquetReader& reader, idx_t row_idx) const {
    return {.reader = reader,
            .column = reader.GetFileMetadata()->schema[row_idx],
            .column_idx = row_idx};
  }
};

//===--------------------------------------------------------------------===//
// KV Meta Data
//===--------------------------------------------------------------------===//

class ParquetKeyValueMetadataProcessor {
 public:
  struct Row {
    ParquetReader& reader;
    const duckdb_parquet::KeyValue& entry;
  };

  static std::span<const ParquetMetadataColumn<Row>> Columns() {
    static const ParquetMetadataColumn<Row> columns[] = {
      {"file_name", LogicalType::VARCHAR,
       [](const Row& row) { return Value(row.reader.file.path); }},
      {"key", LogicalType::BLOB,
       [](const Row& row) { return Value::BLOB_RAW(row.entry.key); }},
      {"value", LogicalType::BLOB,
       [](const Row& row) { return Value::BLOB_RAW(row.entry.value); }},
    };
    return columns;
  }

  void Initialize(ClientContext&, ParquetReader&) {}

  idx_t RowCount(ParquetReader& reader) const {
    return reader.GetFileMetadata()->key_value_metadata.size();
  }

  Row GetRow(ParquetReader& reader, idx_t row_idx) const {
    return {.reader = reader,
            .entry = reader.GetFileMetadata()->key_value_metadata[row_idx]};
  }
};

//===--------------------------------------------------------------------===//
// File Meta Data
//===--------------------------------------------------------------------===//

class ParquetFileMetadataProcessor {
 public:
  struct Row {
    ParquetReader& reader;
    const duckdb_parquet::FileMetaData& meta;
  };

  static std::span<const ParquetMetadataColumn<Row>> Columns() {
    static const ParquetMetadataColumn<Row> columns[] = {
      {"file_name", LogicalType::VARCHAR,
       [](const Row& row) { return Value(row.reader.file.path); }},
      {"created_by", LogicalType::VARCHAR,
       [](const Row& row) {
         return StringIf(row.meta.__isset.created_by, row.meta.created_by);
       }},
      {"num_rows", LogicalType::BIGINT,
       [](const Row& row) { return Value::BIGINT(row.meta.num_rows); }},
      {"num_row_groups", LogicalType::BIGINT,
       [](const Row& row) { return CountValue(row.meta.row_groups.size()); }},
      {"format_version", LogicalType::BIGINT,
       [](const Row& row) { return Value::BIGINT(row.meta.version); }},
      {"encryption_algorithm", LogicalType::VARCHAR,
       [](const Row& row) {
         return StringIf(row.meta.__isset.encryption_algorithm,
                         row.meta.encryption_algorithm.__isset.AES_GCM_V1
                           ? "AES_GCM_V1"
                           : "AES_GCM_CTR_V1");
       }},
      {"footer_signing_key_metadata", LogicalType::VARCHAR,
       [](const Row& row) {
         return StringIf(row.meta.__isset.footer_signing_key_metadata,
                         row.meta.footer_signing_key_metadata);
       }},
      {"file_size_bytes", LogicalType::UBIGINT,
       [](const Row& row) {
         return Value::UBIGINT(row.reader.GetHandle().GetFileSize());
       }},
      {"footer_size", LogicalType::UBIGINT,
       [](const Row& row) {
         return Value::UBIGINT(row.reader.metadata->footer_size);
       }},
      {"column_orders", LogicalType::LIST(LogicalType::VARCHAR),
       [](const Row& row) {
         if (!row.meta.__isset.column_orders) {
           return Value();
         }
         std::vector<Value> column_orders;
         column_orders.reserve(row.meta.column_orders.size());
         for (auto& column_order : row.meta.column_orders) {
           std::ostringstream ss;
           ss << column_order;
           column_orders.push_back(Value(std::move(ss).str()));
         }
         return Value::LIST(LogicalType::VARCHAR, column_orders);
       }},
    };
    return columns;
  }

  void Initialize(ClientContext&, ParquetReader&) {}

  idx_t RowCount(ParquetReader&) const { return 1; }

  Row GetRow(ParquetReader& reader, idx_t) const {
    return {.reader = reader, .meta = *reader.GetFileMetadata()};
  }
};

//===--------------------------------------------------------------------===//
// Bloom Probe
//===--------------------------------------------------------------------===//

class ParquetBloomProbeProcessor {
 public:
  struct Row {
    const ParquetBloomProbeProcessor& processor;
    ParquetReader& reader;
    const duckdb_parquet::RowGroup& row_group;
    idx_t row_group_idx;
  };

  explicit ParquetBloomProbeProcessor(const ParquetBloomProbeBindData& bind)
    : probe_column_name(bind.probe_column_name),
      probe_constant(bind.probe_constant) {}

  static std::span<const ParquetMetadataColumn<Row>> Columns() {
    static const ParquetMetadataColumn<Row> columns[] = {
      {"file_name", LogicalType::VARCHAR,
       [](const Row& row) { return Value(row.reader.file.path); }},
      {"row_group_id", LogicalType::BIGINT,
       [](const Row& row) { return CountValue(row.row_group_idx); }},
      {"bloom_filter_excludes", LogicalType::BOOLEAN,
       [](const Row& row) {
         return Value::BOOLEAN(
           row.processor.Excludes(row.reader, row.row_group));
       }},
    };
    return columns;
  }

  void Initialize(ClientContext& context, ParquetReader& reader);

  idx_t RowCount(ParquetReader& reader) const {
    return reader.GetFileMetadata()->row_groups.size();
  }

  Row GetRow(ParquetReader& reader, idx_t row_idx) const {
    return {.processor = *this,
            .reader = reader,
            .row_group = reader.GetFileMetadata()->row_groups[row_idx],
            .row_group_idx = row_idx};
  }

 private:
  bool Excludes(ParquetReader& reader,
                const duckdb_parquet::RowGroup& row_group) const {
    D_ASSERT(!probe_constant.IsNull());
    return hash_strategy &&
           ParquetStatisticsUtils::BloomFilterExcludes(
             *filter, row_group.columns[probe_column_idx], *transport,
             *allocator, reader.root_schema->children[probe_column_idx],
             *hash_strategy, reader, row_group.ordinal);
  }

  std::string probe_column_name;
  Value probe_constant;
  idx_t probe_column_idx = 0;

  std::unique_ptr<ThriftFileTransport> transport;
  Allocator* allocator = nullptr;
  std::unique_ptr<ExpressionFilter> filter;
  std::optional<ParquetBloomFilterHashStrategy> hash_strategy;
};

void ParquetBloomProbeProcessor::Initialize(ClientContext& context,
                                            ParquetReader& reader) {
  const auto column = absl::c_find_if(reader.columns, [&](const auto& entry) {
    return entry.name == probe_column_name;
  });
  if (column == reader.columns.end()) {
    throw InvalidInputException("Column %s not found in %s", probe_column_name,
                                reader.file.path);
  }
  probe_column_idx = static_cast<idx_t>(column - reader.columns.begin());

  transport =
    std::make_unique<ThriftFileTransport>(context, reader.GetHandle(), false);
  allocator = &BufferAllocator::Get(context);
  filter = ExpressionFilter::CreateComparisonFilter(
    ExpressionType::COMPARE_EQUAL,
    probe_constant.CastAs(context, reader.GetColumns()[probe_column_idx].type));
  hash_strategy = ParquetStatisticsUtils::GetBloomFilterHashStrategy(
    reader.root_schema->children[probe_column_idx],
    reader.GetIntervalBloomFilterVersion());
}

//===--------------------------------------------------------------------===//
// Scan
//===--------------------------------------------------------------------===//

template<typename PROCESSOR, typename ColumnOf>
static void WriteRow(const PROCESSOR& processor, ParquetReader& reader,
                     idx_t row_idx, std::vector<Vector>& output,
                     ColumnOf&& column_of) {
  const auto row = processor.GetRow(reader, row_idx);
  for (idx_t i = 0; i < output.size(); i++) {
    output[i].Append(PROCESSOR::Columns()[column_of(i)].value(row));
  }
}

template<typename PROCESSOR>
struct ParquetMetadataLocalState : public LocalTableFunctionState {
  template<typename... Args>
  explicit ParquetMetadataLocalState(std::vector<column_t> column_ids_p,
                                     const Args&... args)
    : column_ids(std::move(column_ids_p)), processor(args...) {}

  std::vector<column_t> column_ids;
  std::unique_ptr<ParquetReader> reader;
  PROCESSOR processor;
  idx_t row_idx = 0;
  idx_t total_rows = 0;
  idx_t file_idx = 0;
};

template<typename PROCESSOR>
struct ParquetMetadataScan {
  using LocalState = ParquetMetadataLocalState<PROCESSOR>;

  static constexpr bool BLOOM_PROBE =
    std::is_same_v<PROCESSOR, ParquetBloomProbeProcessor>;

  static std::unique_ptr<FunctionData> Bind(
    ClientContext& context, TableFunctionBindInput& input,
    std::vector<LogicalType>& return_types, std::vector<Identifier>& names) {
    // Extract file paths from input using MultiFileReader (handles both single
    // files and arrays)
    auto multi_file_reader = MultiFileReader::CreateDefault("ParquetMetadata");
    auto glob_input = FileGlobInput(FileGlobOptions::FALLBACK_GLOB, "parquet");

    std::unique_ptr<ParquetMetaDataBindData> result;
    if constexpr (BLOOM_PROBE) {
      auto probe_bind_data = std::make_unique<ParquetBloomProbeBindData>();
      D_ASSERT(input.inputs.size() == 3);
      if (input.inputs[1].IsNull() || input.inputs[2].IsNull()) {
        throw InvalidInputException(
          "Can't have NULL parameters for parquet_bloom_probe");
      }
      probe_bind_data->probe_column_name =
        input.inputs[1]
          .CastAs(context, LogicalType::VARCHAR)
          .GetValue<std::string>();
      probe_bind_data->probe_constant = input.inputs[2];
      result = std::move(probe_bind_data);
    } else {
      result = std::make_unique<ParquetMetaDataBindData>();
    }
    result->file_list =
      multi_file_reader->CreateFileList(context, input.inputs[0], glob_input);
    D_ASSERT(!result->file_list->IsEmpty());

    for (auto& column : PROCESSOR::Columns()) {
      names.emplace_back(column.name);
      return_types.emplace_back(column.type);
    }
    return std::move(result);
  }

  static std::unique_ptr<GlobalTableFunctionState> InitGlobal(
    ClientContext& context, TableFunctionInitInput& input) {
    return std::make_unique<ParquetMetadataGlobalState>(
      downCast<ParquetMetaDataBindData>(*input.bind_data).file_list, context);
  }

  static std::unique_ptr<LocalTableFunctionState> InitLocal(
    ExecutionContext& context, TableFunctionInitInput& input,
    GlobalTableFunctionState* global_state) {
    if constexpr (BLOOM_PROBE) {
      return std::make_unique<LocalState>(
        input.column_ids,
        downCast<ParquetBloomProbeBindData>(*input.bind_data));
    } else {
      return std::make_unique<LocalState>(input.column_ids);
    }
  }

  static void Function(ClientContext& context, TableFunctionInput& data_p,
                       DataChunk& output) {
    auto& global_state =
      downCast<ParquetMetadataGlobalState>(*data_p.global_state);
    auto& state = downCast<LocalState>(*data_p.local_state);
    while (state.row_idx == state.total_rows) {
      OpenFileInfo next_file;
      const auto next_file_idx = global_state.NextFile(next_file);
      if (!next_file_idx) {
        return;
      }
      state.reader = std::make_unique<ParquetReader>(context, next_file,
                                                     ParquetOptions(context));
      state.processor.Initialize(context, *state.reader);
      state.total_rows = state.processor.RowCount(*state.reader);
      state.row_idx = 0;
      state.file_idx = *next_file_idx;
    }
    const auto end =
      std::min(state.total_rows, state.row_idx + STANDARD_VECTOR_SIZE);
    for (; state.row_idx < end; state.row_idx++) {
      WriteRow(state.processor, *state.reader, state.row_idx, output.data,
               [&](idx_t i) { return state.column_ids[i]; });
    }
  }

  static OperatorPartitionData GetPartitionData(
    ClientContext& context, TableFunctionGetPartitionInput& input) {
    return OperatorPartitionData(
      downCast<LocalState>(*input.local_state).file_idx);
  }

  static double Progress(ClientContext& context,
                         const FunctionData* bind_data_p,
                         const GlobalTableFunctionState* global_state) {
    return downCast<ParquetMetadataGlobalState>(*global_state).GetProgress() *
           100.0;
  }

  static TableFunction Create(const char* name) {
    FunctionSignature signature;
    signature.AddPositionalOnly("path", LogicalType::VARCHAR);
    if constexpr (BLOOM_PROBE) {
      signature.AddPositionalOnly("column_name", LogicalType::VARCHAR)
        .AddPositionalOnly("value", LogicalType::ANY);
    }
    TableFunction result(name, std::move(signature), Function, Bind, InitGlobal,
                         InitLocal);
    result.table_scan_progress = Progress;
    result.get_partition_data = GetPartitionData;
    result.projection_pushdown = true;
    return result;
  }
};

//===--------------------------------------------------------------------===//
// Full Metadata
//===--------------------------------------------------------------------===//

class FullMetadataProcessor {
 public:
  struct Row {};

  static std::span<const ParquetMetadataColumn<Row>> Columns() {
    static const ParquetMetadataColumn<Row> columns[] = {
      {"parquet_file_metadata", RowsType<ParquetFileMetadataProcessor>()},
      {"parquet_metadata", RowsType<ParquetRowGroupMetadataProcessor>()},
      {"parquet_schema", RowsType<ParquetSchemaProcessor>()},
      {"parquet_kv_metadata", RowsType<ParquetKeyValueMetadataProcessor>()},
    };
    return columns;
  }

  void Initialize(ClientContext& context_p, ParquetReader&) {
    context = &context_p;
  }

  idx_t RowCount(ParquetReader&) const { return 1; }

  void Write(column_t column_id, ParquetReader& reader, Vector& output) const {
    switch (column_id) {
      case 0:
        return WriteRows<ParquetFileMetadataProcessor>(reader, output);
      case 1:
        return WriteRows<ParquetRowGroupMetadataProcessor>(reader, output);
      case 2:
        return WriteRows<ParquetSchemaProcessor>(reader, output);
      default:
        return WriteRows<ParquetKeyValueMetadataProcessor>(reader, output);
    }
  }

 private:
  template<typename PROCESSOR>
  static LogicalType RowsType() {
    child_list_t<LogicalType> fields;
    for (auto& column : PROCESSOR::Columns()) {
      fields.emplace_back(column.name, column.type);
    }
    return LogicalType::LIST(LogicalType::STRUCT(std::move(fields)));
  }

  template<typename PROCESSOR>
  void WriteRows(ParquetReader& reader, Vector& output) const;

  ClientContext* context = nullptr;
};

template<typename PROCESSOR>
void FullMetadataProcessor::WriteRows(ParquetReader& reader,
                                      Vector& output) const {
  PROCESSOR processor;
  processor.Initialize(*context, reader);
  const auto count = processor.RowCount(reader);
  D_ASSERT(output.size() == 0);
  FlatVector::GetDataMutable<list_entry_t>(output)[0] = {0, count};
  FlatVector::ValidityMutable(output).SetValid(0);
  FlatVector::SetSize(output, 1);
  ListVector::Reserve(output, count);
  auto& entries = StructVector::GetEntries(ListVector::GetChildMutable(output));
  for (auto& entry : entries) {
    entry.SetVectorType(VectorType::FLAT_VECTOR);
    FlatVector::ValidityMutable(entry).Initialize(count);
  }
  for (idx_t i = 0; i < count; i++) {
    WriteRow(processor, reader, i, entries,
             [](idx_t column) { return column; });
  }
  ListVector::SetListSize(output, count);
}

template<typename ColumnOf>
static void WriteRow(const FullMetadataProcessor& processor,
                     ParquetReader& reader, idx_t, std::vector<Vector>& output,
                     ColumnOf&& column_of) {
  for (idx_t i = 0; i < output.size(); i++) {
    processor.Write(column_of(i), reader, output[i]);
  }
}

std::vector<TableFunction> ParquetMetadataFunctions() {
  return {
    ParquetMetadataScan<ParquetRowGroupMetadataProcessor>::Create(
      "parquet_metadata"),
    ParquetMetadataScan<ParquetSchemaProcessor>::Create("parquet_schema"),
    ParquetMetadataScan<ParquetKeyValueMetadataProcessor>::Create(
      "parquet_kv_metadata"),
    ParquetMetadataScan<ParquetFileMetadataProcessor>::Create(
      "parquet_file_metadata"),
    ParquetMetadataScan<ParquetBloomProbeProcessor>::Create(
      "parquet_bloom_probe"),
    ParquetMetadataScan<FullMetadataProcessor>::Create("parquet_full_metadata"),
  };
}

}  // namespace duckdb
