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

#include "iresearch/common/vector/map_vector.hpp"
#include "iresearch/function/scalar/list/contains_or_position.hpp"
#include "iresearch/function/scalar/map_functions.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"

namespace duckdb {

static void MapContainsFunction(DataChunk& input, ExpressionState& state,
                                Vector& result) {
  const auto count = input.size();

  const auto& map_vec = input.data[0];
  const auto& key_vec = MapVector::GetKeys(map_vec);
  const auto& arg_vec = input.data[1];

  ListSearchOp<bool>(map_vec, key_vec, arg_vec, result, count,
                     ListSearchState::Get(state));
}

ScalarFunction MapContainsFun::GetFunction() {
  auto key_type = LogicalType::TEMPLATE("K");
  auto val_type = LogicalType::TEMPLATE("V");

  ScalarFunction fun("map_contains", {}, LogicalType::BOOLEAN,
                     MapContainsFunction);
  fun.GetSignature()
    .AddParameter("map", LogicalType::MAP(key_type, val_type))
    .AddParameter("key", key_type);
  fun.SetInitStateCallback(ListSearchState::Init);
  return fun;
}

}  // namespace duckdb
