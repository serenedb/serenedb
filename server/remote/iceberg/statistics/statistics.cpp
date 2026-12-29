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

#include "server/remote/iceberg/statistics/statistics.hpp"

#include <absl/strings/str_cat.h>
#include <fast_float/fast_float.h>

#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/system/printer.hpp"

namespace duckdb {
namespace {

double ParseBoundingBoxValue(const Value& value) {
  const auto& text = StringValue::Get(value);
  double result = 0;
  if (fast_float::from_chars_advanced(
        text.data(), text.data() + text.size(), result,
        fast_float::parse_options{fast_float::chars_format::general |
                                  fast_float::chars_format::allow_leading_plus |
                                  fast_float::chars_format::skip_white_space})
        .ec != std::errc{}) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Could not parse '", text, "' as a double"));
  }
  return result;
}

}  // namespace

IcebergColumnStats IcebergColumnStats::ParseColumnStats(
  const LogicalType& type, std::span<const Value> col_stats,
  ClientContext& context) {
  IcebergColumnStats column_stats(type);
  for (idx_t stats_idx = 0; stats_idx < col_stats.size(); stats_idx++) {
    auto& stats_children = StructValue::GetChildren(col_stats[stats_idx]);
    auto& stats_name = StringValue::Get(stats_children[0]);
    if (stats_name == "min") {
      D_ASSERT(!column_stats.min);
      column_stats.min = StringValue::Get(stats_children[1]);
    } else if (stats_name == "max") {
      D_ASSERT(!column_stats.max);
      column_stats.max = StringValue::Get(stats_children[1]);
    } else if (stats_name == "null_count") {
      D_ASSERT(!column_stats.null_count);
      column_stats.null_count =
        StringUtil::ToUnsigned(StringValue::Get(stats_children[1]));
    } else if (stats_name == "num_values") {
      D_ASSERT(!column_stats.num_values);
      column_stats.num_values =
        StringUtil::ToUnsigned(StringValue::Get(stats_children[1]));
    } else if (stats_name == "column_size_bytes") {
      D_ASSERT(!column_stats.column_size_bytes);
      column_stats.column_size_bytes =
        StringUtil::ToUnsigned(StringValue::Get(stats_children[1]));
    } else if (stats_name == "has_nan") {
      D_ASSERT(!column_stats.contains_nan);
      column_stats.contains_nan = StringValue::Get(stats_children[1]) == "true";
    } else if (stats_name == "nan_count") {
      D_ASSERT(!column_stats.nan_count);
      column_stats.nan_count =
        StringUtil::ToUnsigned(StringValue::Get(stats_children[1]));
    } else if (stats_name == "min_is_exact" || stats_name == "max_is_exact") {
      continue;
    } else if (stats_name == "variant_type") {
      //! Should be handled elsewhere
      continue;
    } else if (stats_name == "bbox_xmin") {
      column_stats.bbox_xmin = ParseBoundingBoxValue(stats_children[1]);
    } else if (stats_name == "bbox_xmax") {
      column_stats.bbox_xmax = ParseBoundingBoxValue(stats_children[1]);
    } else if (stats_name == "bbox_ymin") {
      column_stats.bbox_ymin = ParseBoundingBoxValue(stats_children[1]);
      // xmin/xmax/ymin/ymax are always emitted together by the writer; flag XY
      // once we've seen ymin to know we have at least the 2D bbox.
      column_stats.has_bbox_xy = true;
    } else if (stats_name == "bbox_ymax") {
      column_stats.bbox_ymax = ParseBoundingBoxValue(stats_children[1]);
    } else if (stats_name == "bbox_zmin") {
      column_stats.bbox_zmin = ParseBoundingBoxValue(stats_children[1]);
    } else if (stats_name == "bbox_zmax") {
      column_stats.bbox_zmax = ParseBoundingBoxValue(stats_children[1]);
      column_stats.has_bbox_z = true;
    } else if (stats_name == "bbox_mmin") {
      column_stats.bbox_mmin = ParseBoundingBoxValue(stats_children[1]);
    } else if (stats_name == "bbox_mmax") {
      column_stats.bbox_mmax = ParseBoundingBoxValue(stats_children[1]);
      column_stats.has_bbox_m = true;
    } else if (stats_name == "geo_types") {
      // TODO: Iceberg has no standard manifest field for geometry type set
      continue;
    } else {
      // Ignore other stats types
      DUCKDB_LOG_INFO(context,
                      absl::StrCat("Did not write column stats ", stats_name));
    }
  }
  return column_stats;
}

}  // namespace duckdb
