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

#include "iresearch/types/statistics/list.hpp"
#include "iresearch/types/statistics/struct.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/selection.hpp"
#include "server/function/scalar/list/contains_or_position.hpp"
#include "server/function/scalar/map/functions.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

template<bool AsList>
void MapExtract(DataChunk& args, ExpressionState& state, Vector& result) {
  const auto count = args.size();
  const auto& maps = args.data[0];
  Vector positions(LogicalType::INTEGER, count);
  ListSearchOp<int32_t>(maps, MapVector::GetKeys(maps), args.data[1], positions,
                        count, ListSearchState::Get(state));

  const auto entries = maps.Values<list_entry_t>();
  const auto* offsets = FlatVector::GetData<int32_t>(positions);
  const auto& validity = FlatVector::Validity(positions);
  auto* lists =
    AsList ? FlatVector::GetDataMutable<list_entry_t>(result) : nullptr;
  SelectionVector selected(count);
  idx_t matches = 0;
  for (idx_t row = 0; row < count; ++row) {
    const bool found = validity.RowIsValid(row);
    if constexpr (AsList) {
      lists[row] = {matches, found};
    }
    if (found) {
      selected.set_index(matches++,
                         entries[row].GetValue().offset +
                           UnsafeNumericCast<idx_t>(offsets[row] - 1));
    }
  }

  const auto& values = MapVector::GetValues(maps);
  if constexpr (AsList) {
    FlatVector::SetSize(result, count);
    FlatVector::CopyValidity(result, maps, count);
    ListVector::GetChildMutable(result).Slice(values, selected, matches);
  } else {
    SliceListElements(result, values, selected, matches, validity, count);
  }
}

std::unique_ptr<BaseStatistics> MapExtractValueStats(
  ClientContext&, FunctionStatisticsInput& input) {
  auto& entry_stats = ListStats::GetChildStats(input.child_stats[0]);
  auto value_copy = StructStats::GetChildStats(entry_stats, 1).Copy();
  // missing keys return NULL
  value_copy.Set(StatsInfo::CAN_HAVE_NULL_VALUES);
  if (!input.child_stats[0].CanHaveNoNull() ||
      !input.child_stats[1].CanHaveNoNull()) {
    value_copy.Set(StatsInfo::CANNOT_HAVE_VALID_VALUES);
  }
  return value_copy.ToUnique();
}

}  // namespace

ScalarFunction MapExtractValueFun::GetFunction() {
  auto key_type = LogicalType::TEMPLATE("K");
  auto val_type = LogicalType::TEMPLATE("V");

  ScalarFunction fun({}, val_type, MapExtract<false>);
  fun.GetSignature()
    .AddParameter("map", LogicalType::MAP(key_type, val_type))
    .AddParameter("key", key_type);
  fun.SetStatisticsCallback(MapExtractValueStats);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  fun.SetInitStateCallback(ListSearchState::Init);
  return fun;
}

ScalarFunction MapExtractFun::GetFunction() {
  auto key_type = LogicalType::TEMPLATE("K");
  auto val_type = LogicalType::TEMPLATE("V");

  ScalarFunction fun({}, LogicalType::LIST(val_type), MapExtract<true>);
  fun.GetSignature()
    .AddParameter("map", LogicalType::MAP(key_type, val_type))
    .AddParameter("key", key_type);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  fun.SetInitStateCallback(ListSearchState::Init);
  return fun;
}

}  // namespace duckdb
