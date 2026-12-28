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

#include <optional>
#include <span>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/statistics/base.hpp"

namespace duckdb {

struct IcebergColumnStats {
  explicit IcebergColumnStats(LogicalType type_p) : type(std::move(type_p)) {}

  // Copy constructor
  IcebergColumnStats(const IcebergColumnStats& other);
  IcebergColumnStats& operator=(const IcebergColumnStats& other);
  IcebergColumnStats(IcebergColumnStats&& other) noexcept = default;
  IcebergColumnStats& operator=(IcebergColumnStats&& other) noexcept = default;

  LogicalType type;
  std::optional<std::string> min;
  std::optional<std::string> max;
  std::optional<idx_t> null_count;
  std::optional<idx_t> num_values;
  std::optional<idx_t> column_size_bytes;
  std::optional<bool> contains_nan;
  bool any_valid = true;

  // Geometry bounding-box stats produced by the parquet writer's RETURN_STATS.
  // Z/M halves are only set when the parquet writer emitted them, which it does
  // iff the data actually contained those dimensions.
  bool has_bbox_xy = false;
  bool has_bbox_z = false;
  bool has_bbox_m = false;
  std::optional<idx_t> nan_count;
  double bbox_xmin = 0.0;
  double bbox_xmax = 0.0;
  double bbox_ymin = 0.0;
  double bbox_ymax = 0.0;
  double bbox_zmin = 0.0;
  double bbox_zmax = 0.0;
  double bbox_mmin = 0.0;
  double bbox_mmax = 0.0;

 public:
  std::unique_ptr<BaseStatistics> ToStats() const;
  void MergeStats(const IcebergColumnStats& new_stats);
  IcebergColumnStats Copy() const;
  static IcebergColumnStats ParseColumnStats(const LogicalType& type,
                                             std::span<const Value> col_stats,
                                             ClientContext& context);

 private:
  std::unique_ptr<BaseStatistics> CreateNumericStats() const;
  std::unique_ptr<BaseStatistics> CreateStringStats() const;
};

}  // namespace duckdb
