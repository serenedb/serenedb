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

#include "server/remote/iceberg/statistics/data_file_stats.hpp"

#include <absl/strings/str_join.h>

#include "iresearch/types/geometry.hpp"
#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/execution/dml/row_checks.hpp"
#include "server/remote/iceberg/expression/value.hpp"
#include "server/remote/iceberg/metadata/table_schema.hpp"
#include "server/remote/iceberg/statistics/metrics_mode.hpp"
#include "server/remote/iceberg/statistics/statistics.hpp"
#include "server/remote/iceberg/statistics/variant_statistics.hpp"

namespace duckdb {
namespace {

static bool HasMapParent(std::span<const std::string> column_names,
                         const IcebergTableSchema& table_schema) {
  std::vector<Identifier> path;
  for (idx_t i = 0; i + 1 < column_names.size(); i++) {
    path.emplace_back(column_names[i]);
    auto column = table_schema.GetFromPath(path, nullptr);
    if (column && column->type.id() == LogicalTypeId::MAP) {
      return true;
    }
  }
  return false;
}

static std::string GetColumnNameBySourceId(const IcebergTableSchema& schema,
                                           idx_t source_id) {
  return schema.GetColumnByFieldId(source_id).name;
}

static std::string ParseQuotedValue(const std::string& input, idx_t& pos) {
  if (pos >= input.size() || input[pos] != '"') {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Failed to parse quoted value - expected a quote"));
  }
  std::string result;
  pos++;
  for (; pos < input.size(); pos++) {
    if (input[pos] == '"') {
      pos++;
      if (pos < input.size() && input[pos] == '"') {
        result += '"';
        continue;
      }
      return result;
    }
    result += input[pos];
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("Failed to parse quoted value - unterminated quote"));
}

static std::vector<std::string> ParseQuotedList(const std::string& input,
                                                char list_separator) {
  std::vector<std::string> result;
  if (input.empty()) {
    return result;
  }
  idx_t pos = 0;
  while (true) {
    result.push_back(ParseQuotedValue(input, pos));
    if (pos >= input.size()) {
      break;
    }
    if (input[pos] != list_separator) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Failed to parse list - expected a ",
                              std::string_view(&list_separator, 1)));
    }
    pos++;
  }
  return result;
}

}  // namespace

void IcebergDataFileStats::PopulateFromReturnStats(
  ClientContext& context, IcebergDataFile& data_file, const Value& column_stats,
  const IcebergTableMetadata& table_metadata, std::string_view table_name) {
  if (column_stats.IsNull()) {
    return;
  }

  auto table_current_schema_id = table_metadata.GetCurrentSchemaId();
  auto& ic_schema = table_metadata.GetSchemaFromId(table_current_schema_id);
  auto& map_children = MapValue::GetChildren(column_stats);

  //! Variant columns emit stats for shredded containers and leaves --
  //! accumulate them per variant column and serialize bounds once all entries
  //! are seen.
  irs::containers::FlatHashMap<int32_t, IcebergVariantBounds> variant_bounds;
  auto default_metrics = GetDefaultMetricsConfig(table_metadata);

  for (idx_t col_idx = 0; col_idx < map_children.size(); col_idx++) {
    auto& struct_children = StructValue::GetChildren(map_children[col_idx]);
    auto& col_name = StringValue::Get(struct_children[0]);
    auto& col_stats = MapValue::GetChildren(struct_children[1]);
    auto column_names = ParseQuotedList(col_name, '.');
    if (column_names[0] == "_row_id") {
      continue;
    }

    optional_idx name_offset;
    auto column_info_p =
      ic_schema.GetFromPath(StringsToIdentifiers(column_names), &name_offset);
    if (!column_info_p) {
      auto normalized_col_name = absl::StrJoin(column_names, ".");
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG(
          "Column '", normalized_col_name,
          "' can not be found in the schema, but returned by RETURN_STATS"));
    }
    if (name_offset.IsValid()) {
      variant_bounds[column_info_p->id].AddStatsEntry(
        column_names, name_offset.GetIndex(), col_stats);
      continue;
    }
    auto& column_info = *column_info_p;
    auto stats = IcebergColumnStats::ParseColumnStats(column_info.type,
                                                      col_stats, context);

    //! Map descendants include placeholders for empty maps in their leaf null
    //! counts. The map's own container counts distinguish empty maps from null
    //! maps.
    const bool is_map_leaf =
      stats.column_size_bytes && HasMapParent(column_names, ic_schema);
    if (!is_map_leaf && column_info.required && stats.null_count &&
        *stats.null_count > 0) {
      sdb::connector::ThrowNullValue(table_name,
                                     absl::StrJoin(column_names, "."));
    }

    auto metrics = GetColumnMetricsConfig(table_metadata, default_metrics,
                                          absl::StrJoin(column_names, "."));
    if (metrics.mode == IcebergMetricsMode::NONE) {
      continue;
    }
    const bool write_bounds = metrics.mode == IcebergMetricsMode::TRUNCATE ||
                              metrics.mode == IcebergMetricsMode::FULL;

    if (write_bounds && stats.min) {
      auto serialized_value = IcebergValue::SerializeValue(
        *stats.min, column_info.type, SerializeBound::LOWER_BOUND, metrics);
      if (serialized_value.HasError()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG(serialized_value.GetError()));
      } else if (serialized_value.HasValue()) {
        data_file.lower_bounds[column_info.id] = serialized_value.GetValue();
      }
    }
    if (write_bounds && stats.max) {
      auto serialized_value = IcebergValue::SerializeValue(
        *stats.max, column_info.type, SerializeBound::UPPER_BOUND, metrics);
      if (serialized_value.HasError()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG(serialized_value.GetError()));
      } else if (serialized_value.HasValue()) {
        data_file.upper_bounds[column_info.id] = serialized_value.GetValue();
      }
    }
    //! Iceberg v3 Appendix D geometry bounding-box encoding.
    if (write_bounds && column_info.type.id() == LogicalTypeId::GEOMETRY &&
        stats.has_bbox_xy) {
      std::vector<double> lower{stats.bbox_xmin, stats.bbox_ymin};
      std::vector<double> upper{stats.bbox_xmax, stats.bbox_ymax};
      if (stats.has_bbox_z) {
        lower.push_back(stats.bbox_zmin);
        upper.push_back(stats.bbox_zmax);
      } else if (stats.has_bbox_m) {
        //! Spark treats a 3-double bound as XYZ always; pad Z with
        //! ±infinity so XYM encodes unambiguously as 4D.
        const auto z_max = GeometryExtent::UNKNOWN_MAX;
        const auto z_min = GeometryExtent::UNKNOWN_MIN;
        lower.push_back(z_min);
        upper.push_back(z_max);
      }
      if (stats.has_bbox_m) {
        lower.push_back(stats.bbox_mmin);
        upper.push_back(stats.bbox_mmax);
      }
      const auto byte_count = lower.size() * sizeof(double);
      data_file.lower_bounds[column_info.id] =
        Value::BLOB(const_data_ptr_cast<double>(lower.data()), byte_count);
      data_file.upper_bounds[column_info.id] =
        Value::BLOB(const_data_ptr_cast<double>(upper.data()), byte_count);
    }
    if (stats.column_size_bytes) {
      data_file.column_sizes[column_info.id] = *stats.column_size_bytes;
    }
    if (stats.null_count) {
      data_file.null_value_counts[column_info.id] = *stats.null_count;
    }
    if (stats.nan_count) {
      data_file.nan_value_counts[column_info.id] = *stats.nan_count;
    }
    if (stats.num_values) {
      //! Iceberg value_counts includes nulls; Parquet num_values matches.
      data_file.value_counts[column_info.id] = *stats.num_values;
    }
  }

  for (auto& entry : variant_bounds) {
    auto variant_metrics =
      GetColumnMetricsConfig(table_metadata, default_metrics,
                             GetColumnNameBySourceId(ic_schema, entry.first));
    if (variant_metrics.mode != IcebergMetricsMode::TRUNCATE &&
        variant_metrics.mode != IcebergMetricsMode::FULL) {
      continue;
    }
    std::optional<std::string> lower_blob;
    std::optional<std::string> upper_blob;
    if (!entry.second.Finalize(context, lower_blob, upper_blob)) {
      continue;
    }
    if (lower_blob) {
      data_file.lower_bounds[entry.first] = Value::BLOB_RAW(*lower_blob);
    }
    if (upper_blob) {
      data_file.upper_bounds[entry.first] = Value::BLOB_RAW(*upper_blob);
    }
  }
}

}  // namespace duckdb
