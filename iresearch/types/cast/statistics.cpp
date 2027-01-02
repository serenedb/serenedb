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

#include "iresearch/types/cast/statistics.hpp"

#include "iresearch/types/cast/fidelity.hpp"
#include "iresearch/types/statistics/array.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/geometry.hpp"
#include "iresearch/types/statistics/list.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/statistics/struct.hpp"
#include "iresearch/types/statistics/variant.hpp"
#include "iresearch/utils/geo/sphere.hpp"

namespace duckdb {

std::unique_ptr<BaseStatistics> CastStatistics::PropagateBounds(
  const BaseStatistics& stats, const LogicalType& target,
  absl::FunctionRef<bool(BaseStatistics&)> cast_bounds) {
  const bool has_values = stats.CanHaveNoNull();
  if (stats.GetStatsType() != StatisticsType::NUMERIC_STATS ||
      (has_values && (!NumericStats::HasMinMax(stats) ||
                      NumericStats::HoldsValuesBelowInfinity(stats)))) {
    return nullptr;
  }
  auto result = NumericStats::CreateEmpty(target);
  result.CopyBase(stats);
  if (has_values && !cast_bounds(result)) {
    return nullptr;
  }
  return result.ToUnique();
}

bool CastStatistics::CanPropagate(const LogicalType& source,
                                  const LogicalType& target) {
  if (source == target) {
    return true;
  }
  return TypeIsNumeric(source.InternalType()) &&
         TypeIsNumeric(target.InternalType()) && CastKeepsOrder(source, target);
}

static std::unique_ptr<BaseStatistics> StatisticsPropagateVariant(
  const BaseStatistics& input, const LogicalType& target) {
  if (target.IsNested() || target.id() == LogicalTypeId::VARIANT) {
    // only try this for non-nested
    return nullptr;
  }
  if (!VariantStats::IsShredded(input)) {
    // not shredded
    return nullptr;
  }
  auto structured_type = VariantStats::GetShreddedStructuredType(input);
  auto& shredded_stats = VariantStats::GetShreddedStats(input);
  if (!VariantShreddedStats::IsFullyShredded(shredded_stats)) {
    // this field might be partially shredded - skip stats propagation
    return nullptr;
  }
  // extract the typed stats
  auto& typed_stats = VariantStats::GetTypedStats(shredded_stats);
  std::unique_ptr<BaseStatistics> result;
  if (structured_type == target) {
    // type matches - return stats directly
    result = typed_stats.ToUnique();
  } else {
    // typed stats don't match - try to cast
    result = CastStatistics::TryPropagate(typed_stats, structured_type, target);
  }
  if (result && input.CanHaveNull()) {
    result->SetHasNull();
  }
  return result;
}

static std::unique_ptr<BaseStatistics> StatisticsPropagateArrayToList(
  const BaseStatistics& input, const LogicalType& source,
  const LogicalType& target) {
  D_ASSERT(source.id() == LogicalTypeId::ARRAY);
  D_ASSERT(target.id() == LogicalTypeId::LIST);

  auto& source_child_type = ArrayType::GetChildType(source);
  auto& target_child_type = ListType::GetChildType(target);
  if (source_child_type != target_child_type ||
      input.GetStatsType() != StatisticsType::ARRAY_STATS) {
    return nullptr;
  }

  auto result = ListStats::CreateEmpty(target);
  result.CopyBase(input);
  ListStats::GetChildStats(result).Copy(ArrayStats::GetChildStats(input));
  return result.ToUnique();
}

std::unique_ptr<BaseStatistics> CastStatistics::TryPropagate(
  const BaseStatistics& stats, const LogicalType& source,
  const LogicalType& target) {
  if (source.id() == LogicalTypeId::VARIANT) {
    return StatisticsPropagateVariant(stats, target);
  }
  if (target.id() == LogicalTypeId::VARIANT) {
    // the cast shreds every value into a single bucket - mirror the (possibly
    // nested) source as typed stats
    return VariantStats::StatisticsPropagateToVariant(source, stats);
  }
  if (GeoType::IsGeo(source) && source.id() == target.id()) {
    // A geometry -> geometry cast only changes CRS metadata, not coordinates,
    // so the bounding box, type set and null-ness are unchanged: propagate the
    // statistics as-is.
    return stats.Copy().ToUnique();
  }
  if (GeoType::IsGeo(source) && GeoType::IsGeo(target)) {
    auto result = GeometryStats::CreateUnknown(target);
    result.CopyBase(stats);
    auto& data = GeometryStats::GetDataUnsafe(result);
    data = GeometryStats::GetDataUnsafe(stats);
    data.extent = ModelOf(target) == GeometryModel::SPHERE
                    ? irs::geo::CoverArcs(data.extent)
                    : irs::geo::SphereToPlane(data.extent);
    return result.ToUnique();
  }
  if (source.id() == LogicalTypeId::ARRAY &&
      target.id() == LogicalTypeId::LIST) {
    return StatisticsPropagateArrayToList(stats, source, target);
  }
  if (!CanPropagate(source, target)) {
    return nullptr;
  }
  return PropagateBounds(stats, target, [&](BaseStatistics& result) {
    auto min = NumericStats::Min(stats).DefaultTryCastAs(target);
    auto max = NumericStats::Max(stats).DefaultTryCastAs(target);
    if (!min || !max) {
      return false;
    }
    NumericStats::SetMin(result, *min);
    NumericStats::SetMax(result, *max);
    return true;
  });
}

std::unique_ptr<BaseStatistics> CastStatistics::Propagate(
  CastStatisticsInput& input) {
  return TryPropagate(input.child_stats, input.source_type, input.target_type);
}

}  // namespace duckdb
