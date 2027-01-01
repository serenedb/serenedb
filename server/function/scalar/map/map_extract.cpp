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
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/map.hpp"
#include "server/function/scalar/list/contains_or_position.hpp"
#include "server/function/scalar/list/take_rows.hpp"
#include "server/function/scalar/map/functions.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

static void MapExtractValueFunc(DataChunk& args, ExpressionState& state,
                                Vector& result) {
  const auto count = args.size();
  const auto& maps = args.data[0];
  Vector positions(LogicalType::INTEGER, count);
  ListSearchOp<int32_t>(maps, MapVector::GetKeys(maps), args.data[1], positions,
                        count, ListSearchState::Get(state));

  const auto map_entries = maps.Values<list_entry_t>();
  const auto position_entries = positions.Values<int32_t>();
  TakeRowsOrNull(result, MapVector::GetValues(maps), count,
                 [&](idx_t row) -> optional_idx {
                   const auto map = map_entries[row];
                   const auto position = position_entries[row];
                   if (!map.IsValid() || !position.IsValid()) {
                     return optional_idx::Invalid();
                   }
                   return map.GetValue().offset +
                          static_cast<idx_t>(position.GetValue() - 1);
                 });
}

static bool HoldsTextsOrLists(const LogicalType& type) {
  return TypeVisitor::Contains(type, [](const LogicalType& part) {
    return part.id() == LogicalTypeId::VARIANT ||
           part.InternalType() == PhysicalType::VARCHAR ||
           part.InternalType() == PhysicalType::LIST;
  });
}

static void MapExtractListFunc(DataChunk& args, ExpressionState& state,
                               Vector& result) {
  const auto count = args.size();
  const auto& maps = args.data[0];
  Vector positions(LogicalType::INTEGER, count);
  ListSearchOp<int32_t>(maps, MapVector::GetKeys(maps), args.data[1], positions,
                        count, ListSearchState::Get(state));

  const auto map_entries = maps.Values<list_entry_t>();
  const auto position_entries = positions.Values<int32_t>();
  SelectionVector rows(count);
  idx_t found = 0;
  auto lists = FlatVector::Writer<list_entry_t>(result, count);
  for (idx_t row = 0; row < count; ++row) {
    const auto map = map_entries[row];
    if (!map.IsValid()) {
      lists.WriteNull();
      continue;
    }
    const auto position = position_entries[row];
    lists.WriteValue({found, position.IsValid()});
    if (position.IsValid()) {
      rows.set_index(found++, map.GetValue().offset +
                                static_cast<idx_t>(position.GetValue() - 1));
    }
  }
  const auto& source = MapVector::GetValues(maps);
  if (!HoldsTextsOrLists(source.GetType())) {
    ListVector::Append(result, source, rows, found);
    return;
  }
  auto& values = ListVector::GetChildMutable(result);
  values.Reference(source);
  values.Flatten(rows, found);
}

static std::unique_ptr<BaseStatistics> MapExtractValueStats(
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

ScalarFunction MapExtractValueFun::GetFunction() {
  auto key_type = LogicalType::TEMPLATE("K");
  auto val_type = LogicalType::TEMPLATE("V");

  ScalarFunction fun({}, val_type, MapExtractValueFunc);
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

  ScalarFunction fun({}, LogicalType::LIST(val_type), MapExtractListFunc);
  fun.GetSignature()
    .AddParameter("map", LogicalType::MAP(key_type, val_type))
    .AddParameter("key", key_type);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  fun.SetInitStateCallback(ListSearchState::Init);
  return fun;
}

}  // namespace duckdb
