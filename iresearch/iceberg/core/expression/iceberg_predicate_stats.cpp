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

#include "iresearch/iceberg/core/expression/iceberg_predicate_stats.hpp"

#include "iresearch/common/types/geometry.hpp"
#include "iresearch/iceberg/core/expression/iceberg_value.hpp"
#include "iresearch/iceberg/iceberg_logging.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/storage/statistics/geometry_stats.hpp"

namespace duckdb {

void IcebergPredicateStats::SetLowerBound(const Value& new_lower_bound) {
  lower_bound = new_lower_bound;
}

void IcebergPredicateStats::SetUpperBound(const Value& new_upper_bound) {
  upper_bound = new_upper_bound;
}

bool IcebergPredicateStats::BoundsAreNull() const {
  return lower_bound && upper_bound && lower_bound->IsNull() &&
         upper_bound->IsNull();
}

static std::shared_ptr<BaseStatistics> BuildGeometryStats(
  const Value& lower_bound, const Value& upper_bound, const LogicalType& type) {
  if (lower_bound.IsNull() || upper_bound.IsNull()) {
    return nullptr;
  }
  auto lower_blob = lower_bound.GetValueUnsafe<string_t>();
  auto upper_blob = upper_bound.GetValueUnsafe<string_t>();
  const auto lower_coordinate_card = lower_blob.GetSize() / sizeof(double);
  const auto upper_coordinate_card = upper_blob.GetSize() / sizeof(double);
  if (lower_coordinate_card < 2 || upper_coordinate_card < 2) {
    return nullptr;
  }
  const auto* lo = reinterpret_cast<const double*>(lower_blob.GetData());
  const auto* hi = reinterpret_cast<const double*>(upper_blob.GetData());

  auto stats =
    std::make_shared<BaseStatistics>(GeometryStats::CreateUnknown(type));
  auto& extent = GeometryStats::GetExtent(*stats);
  extent.x_min = lo[0];
  extent.y_min = lo[1];
  extent.x_max = hi[0];
  extent.y_max = hi[1];
  if (lower_coordinate_card >= 3 && upper_coordinate_card >= 3) {
    extent.z_min = lo[2];
    extent.z_max = hi[2];
  }
  if (lower_coordinate_card >= 4 && upper_coordinate_card >= 4) {
    extent.m_min = lo[3];
    extent.m_max = hi[3];
  }
  return stats;
}

IcebergPredicateStats IcebergPredicateStats::DeserializeBounds(
  ClientContext& context, const Value& lower_bound, const Value& upper_bound,
  const std::string& name, const LogicalType& type) {
  IcebergPredicateStats result;
  if (type.id() == LogicalTypeId::GEOMETRY) {
    result.geometry_stats = BuildGeometryStats(lower_bound, upper_bound, type);
    if (!result.geometry_stats) {
      result.lower_bound.reset();
      result.upper_bound.reset();
    }
    return result;
  }

  if (!lower_bound.IsNull()) {
    D_ASSERT(lower_bound.type().id() == LogicalTypeId::BLOB);
    auto deserialized =
      IcebergValue::DeserializeValue(lower_bound.GetValueUnsafe<string_t>(),
                                     type, SerializeBound::LOWER_BOUND);
    if (deserialized.HasError()) {
      // Bounds are optional, so omit one that cannot be deserialized rather
      // than failing the scan.
      DUCKDB_LOG(context, IcebergLogType,
                 "Omitting invalid lower bound for column '%s' of type %s",
                 name, type.ToString());
    } else {
      result.SetLowerBound(deserialized.GetValue());
    }
  }
  if (!upper_bound.IsNull()) {
    D_ASSERT(upper_bound.type().id() == LogicalTypeId::BLOB);
    auto deserialized =
      IcebergValue::DeserializeValue(upper_bound.GetValueUnsafe<string_t>(),
                                     type, SerializeBound::UPPER_BOUND);
    if (deserialized.HasError()) {
      // Bounds are optional, so omit one that cannot be deserialized rather
      // than failing the scan.
      DUCKDB_LOG(context, IcebergLogType,
                 "Omitting invalid upper bound for column '%s' of type %s",
                 name, type.ToString());
    } else {
      result.SetUpperBound(deserialized.GetValue());
    }
  }
  return result;
}

}  // namespace duckdb
