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

#include "server/remote/iceberg/statistics/predicate_stats.hpp"

#include <algorithm>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/types/geometry.hpp"
#include "iresearch/types/statistics/geometry.hpp"
#include "iresearch/utils/helper.hpp"
#include "server/remote/iceberg/expression/value.hpp"
#include "server/remote/iceberg/logging.hpp"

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
  const auto low = lower_bound.GetValueUnsafe<string_t>();
  const auto high = upper_bound.GetValueUnsafe<string_t>();
  const auto axes = std::min(low.GetSize(), high.GetSize()) / sizeof(double);
  if (axes < 2) {
    return nullptr;
  }
  const auto side = [](const string_t& bound, size_t axis) {
    return Load<double>(const_data_ptr_cast(bound.GetData()) +
                        axis * sizeof(double));
  };
  auto stored = GeometryExtent::Unknown();
  stored.x_min = side(low, 0);
  stored.y_min = side(low, 1);
  stored.x_max = side(high, 0);
  stored.y_max = side(high, 1);
  if (axes >= 3) {
    stored.z_min = side(low, 2);
    stored.z_max = side(high, 2);
  }
  if (axes >= 4) {
    stored.m_min = side(low, 3);
    stored.m_max = side(high, 3);
  }
  const auto extent = stored.KnownAxes(ModelOf(type));
  if (!extent.HasXY()) {
    return nullptr;
  }
  auto stats =
    std::make_shared<BaseStatistics>(GeometryStats::CreateUnknown(type));
  GeometryStats::GetExtent(*stats) = extent;
  return stats;
}

IcebergPredicateStats IcebergPredicateStats::DeserializeBounds(
  ClientContext& context, const Value& lower_bound, const Value& upper_bound,
  const std::string& name, const LogicalType& type) {
  IcebergPredicateStats result;
  if (GeoType::IsGeo(type)) {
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
