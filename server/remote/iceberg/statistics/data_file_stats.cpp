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
#include "server/remote/iceberg/statistics/variant_statistics.hpp"

namespace duckdb {
namespace {

bool HasMapParent(std::span<const Identifier> path,
                  const IcebergTableSchema& table_schema) {
  for (idx_t depth = 1; depth < path.size(); depth++) {
    auto column = table_schema.GetFromPath(path.first(depth), nullptr);
    if (column && column->type.id() == LogicalTypeId::MAP) {
      return true;
    }
  }
  return false;
}

std::string GetColumnNameBySourceId(const IcebergTableSchema& schema,
                                    idx_t source_id) {
  return schema.GetColumnByFieldId(source_id).name;
}

}  // namespace

void IcebergDataFileStats::Populate(
  ClientContext& context, IcebergDataFile& data_file,
  std::span<const CopyFunctionColumnStatistics> column_statistics,
  const IcebergTableMetadata& table_metadata, std::string_view table_name) {
  auto table_current_schema_id = table_metadata.GetCurrentSchemaId();
  auto& ic_schema = table_metadata.GetSchemaFromId(table_current_schema_id);

  //! Variant columns emit stats for shredded containers and leaves --
  //! accumulate them per variant column and serialize bounds once all entries
  //! are seen.
  irs::containers::FlatHashMap<int32_t, IcebergVariantBounds> variant_bounds;
  auto default_metrics = GetDefaultMetricsConfig(table_metadata);

  for (const auto& stats : column_statistics) {
    if (stats.path[0] == "_row_id") {
      continue;
    }

    optional_idx name_offset;
    auto column_info_p = ic_schema.GetFromPath(stats.path, &name_offset);
    if (!column_info_p) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Column '",
                absl::StrJoin(stats.path, ".", IdentifierNameFormatter()),
                "' can not be found in the schema, but is in a written file"));
    }
    if (name_offset.IsValid()) {
      variant_bounds[column_info_p->id].AddStatsEntry(stats,
                                                      name_offset.GetIndex());
      continue;
    }
    auto& column_info = *column_info_p;
    const auto name = absl::StrJoin(stats.path, ".", IdentifierNameFormatter());

    //! Map descendants include placeholders for empty maps in their leaf null
    //! counts. The map's own container counts distinguish empty maps from null
    //! maps.
    if (column_info.required && stats.null_count > 0 &&
        !(stats.column_size_bytes && HasMapParent(stats.path, ic_schema))) {
      sdb::connector::ThrowNullValue(table_name, name);
    }

    auto metrics =
      GetColumnMetricsConfig(table_metadata, default_metrics, name);
    if (metrics.mode == IcebergMetricsMode::NONE) {
      continue;
    }
    const bool write_bounds = metrics.mode == IcebergMetricsMode::TRUNCATE ||
                              metrics.mode == IcebergMetricsMode::FULL;

    if (write_bounds && !stats.min.IsNull()) {
      auto serialized_value = IcebergValue::SerializeValue(
        stats.min, column_info.type, SerializeBound::LOWER_BOUND, metrics);
      if (serialized_value.HasError()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG(serialized_value.GetError()));
      } else if (serialized_value.HasValue()) {
        data_file.lower_bounds[column_info.id] = serialized_value.GetValue();
      }
    }
    if (write_bounds && !stats.max.IsNull()) {
      auto serialized_value = IcebergValue::SerializeValue(
        stats.max, column_info.type, SerializeBound::UPPER_BOUND, metrics);
      if (serialized_value.HasError()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG(serialized_value.GetError()));
      } else if (serialized_value.HasValue()) {
        data_file.upper_bounds[column_info.id] = serialized_value.GetValue();
      }
    }
    //! Iceberg v3 Appendix D geometry bounding-box encoding.
    if (write_bounds && column_info.type.id() == LogicalTypeId::GEOMETRY &&
        stats.geo_stats && stats.geo_stats->extent.HasXY()) {
      const auto& bbox = stats.geo_stats->extent;
      std::vector<double> lower{bbox.x_min, bbox.y_min};
      std::vector<double> upper{bbox.x_max, bbox.y_max};
      if (bbox.HasZ()) {
        lower.push_back(bbox.z_min);
        upper.push_back(bbox.z_max);
      } else if (bbox.HasM()) {
        //! Spark treats a 3-double bound as XYZ always; pad Z with
        //! ±infinity so XYM encodes unambiguously as 4D.
        const auto z_max = GeometryExtent::UNKNOWN_MAX;
        const auto z_min = GeometryExtent::UNKNOWN_MIN;
        lower.push_back(z_min);
        upper.push_back(z_max);
      }
      if (bbox.HasM()) {
        lower.push_back(bbox.m_min);
        upper.push_back(bbox.m_max);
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
    data_file.null_value_counts[column_info.id] = stats.null_count;
    if (stats.nan_count) {
      data_file.nan_value_counts[column_info.id] = *stats.nan_count;
    }
    //! Iceberg value_counts includes nulls; Parquet num_values matches.
    data_file.value_counts[column_info.id] = stats.num_values;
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
