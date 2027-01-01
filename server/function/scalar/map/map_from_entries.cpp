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

#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/map.hpp"
#include "server/function/scalar/map/functions.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

static void MapFromEntriesFunction(DataChunk& args, ExpressionState& state,
                                   Vector& result) {
  auto count = args.size();

  MapUtil::ReinterpretMap(result, args.data[0]);
  MapVector::MapConversionVerify(result, count);
}

ScalarFunction MapFromEntriesFun::GetFunction() {
  auto key_type = LogicalType::TEMPLATE("K");
  auto val_type = LogicalType::TEMPLATE("V");
  auto map_type = LogicalType::MAP(key_type, val_type);
  auto row_type = LogicalType::TUPLE({key_type, val_type});

  ScalarFunction fun({}, map_type, MapFromEntriesFunction);
  fun.GetSignature().AddParameter("map", LogicalType::LIST(row_type));
  fun.SetNullHandling(FunctionNullHandling::DEFAULT_NULL_HANDLING);

  fun.SetFallible();
  return fun;
}

}  // namespace duckdb
