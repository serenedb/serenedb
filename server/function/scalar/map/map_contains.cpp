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

#include "iresearch/vector/map.hpp"
#include "server/function/scalar/list/contains_or_position.hpp"
#include "server/function/scalar/map/functions.hpp"
#include "server/planner/expression/cast.hpp"

namespace duckdb {

static void MapContainsFunction(DataChunk& input, ExpressionState& state,
                                Vector& result) {
  ListSearchOp<bool>(input.data[0], ListPart::MAP_KEYS, input.data[1], result,
                     input.size(), state);
}

ScalarFunction MapContainsFun::GetFunction() {
  auto key_type = LogicalType::TEMPLATE("K");
  auto val_type = LogicalType::TEMPLATE("V");

  ScalarFunction fun("map_contains", {}, LogicalType::BOOLEAN,
                     MapContainsFunction);
  fun.GetSignature()
    .AddParameter("map", LogicalType::MAP(key_type, val_type))
    .AddParameter("key", key_type);
  fun.SetInitStateCallback(InitListSearch);
  return fun;
}

}  // namespace duckdb
