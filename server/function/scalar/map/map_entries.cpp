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

#include <utility>

#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/function/scalar/map/functions.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

// Reverse of map_from_entries
static void MapEntriesFunction(DataChunk& args, ExpressionState& state,
                               Vector& result) {
  auto count = args.size();

  const auto& map = args.data[0];
  if (map.GetType().id() == LogicalTypeId::SQLNULL) {
    ConstantVector::SetNull(result, count_t(count));
    return;
  }
  MapUtil::ReinterpretMap(result, map);
}

ScalarFunction MapEntriesFun::GetFunction() {
  auto key_type = LogicalType::TEMPLATE("K");
  auto val_type = LogicalType::TEMPLATE("V");
  auto map_type = LogicalType::MAP(key_type, val_type);
  auto row_type = LogicalType::STRUCT({{"key", key_type}, {"value", val_type}});

  ScalarFunction fun({}, LogicalType::LIST(row_type), MapEntriesFunction);
  fun.GetSignature().AddParameter("map", map_type);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return fun;
}

}  // namespace duckdb
