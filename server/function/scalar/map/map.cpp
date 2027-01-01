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

#include <utility>

#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/function/scalar/map/functions.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

static void MapFunctionEmptyInput(Vector& result, const idx_t row_count) {
  // If no chunk is set in ExpressionExecutor::ExecuteExpression
  // (args.data.empty(), e.g., in SELECT MAP()), then we always pass a row_count
  // of 1.
  result.SetVectorType(VectorType::CONSTANT_VECTOR);
  ListVector::SetListSize(result, 0);

  auto result_data = ConstantVector::GetData<list_entry_t>(result);
  result_data[0] = list_entry_t();
  result.Verify();
}

static bool MapIsNull(DataChunk& chunk) {
  if (chunk.data.empty()) {
    return false;
  }
  D_ASSERT(chunk.data.size() == 2);
  const auto& keys = chunk.data[0];
  const auto& values = chunk.data[1];

  if (keys.GetType().id() == LogicalTypeId::SQLNULL) {
    return true;
  }
  if (values.GetType().id() == LogicalTypeId::SQLNULL) {
    return true;
  }
  return false;
}

static void MapFunction(DataChunk& args, ExpressionState&, Vector& result) {
  // internal MAP representation
  // - LIST-vector that contains STRUCTs as child entries
  // - STRUCTs have exactly two fields, a key-field, and a value-field
  // - key names are unique
  D_ASSERT(result.GetType().id() == LogicalTypeId::MAP);
  if (MapIsNull(args)) {
    auto& validity = FlatVector::ValidityMutable(result);
    validity.SetInvalid(0);
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
    return;
  }

  auto row_count = args.size();

  // early-out, if no data
  if (args.data.empty()) {
    return MapFunctionEmptyInput(result, row_count);
  }

  auto& keys = args.data[0];
  auto& values = args.data[1];

  // a LIST vector, where each row contains a LIST of KEYS
  UnifiedVectorFormat keys_data;
  keys.ToUnifiedFormat(keys_data);
  auto keys_entries = UnifiedVectorFormat::GetData<list_entry_t>(keys_data);

  // the KEYs child vector
  auto& keys_child_vector = ListVector::GetChildMutable(keys);

  // a LIST vector, where each row contains a LIST of VALUES
  UnifiedVectorFormat values_data;
  values.ToUnifiedFormat(values_data);
  auto values_entries = UnifiedVectorFormat::GetData<list_entry_t>(values_data);

  // the VALUEs child vector
  auto& values_child_vector = ListVector::GetChildMutable(values);

  // a LIST vector, where each row contains a MAP (LIST of STRUCTs)
  auto result_entries = FlatVector::Writer<list_entry_t>(result, row_count);

  // get the resulting size of the key/value child lists
  idx_t result_child_size = 0;
  for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
    auto keys_idx = keys_data.sel->get_index(row_idx);
    auto values_idx = values_data.sel->get_index(row_idx);
    if (!keys_data.validity.RowIsValid(keys_idx) ||
        !values_data.validity.RowIsValid(values_idx)) {
      continue;
    }
    auto keys_entry = keys_entries[keys_idx];
    result_child_size += keys_entry.length;
  }

  // we need to slice potential non-flat vectors
  SelectionVector sel_keys(result_child_size);
  SelectionVector sel_values(result_child_size);
  idx_t offset = 0;
  MapValidityChecker key_checker(keys, keys_child_vector);

  for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
    auto keys_idx = keys_data.sel->get_index(row_idx);
    auto values_idx = values_data.sel->get_index(row_idx);

    // NULL MAP
    if (!keys_data.validity.RowIsValid(keys_idx) ||
        !values_data.validity.RowIsValid(values_idx)) {
      result_entries.WriteNull();
      continue;
    }

    auto keys_entry = keys_entries[keys_idx];
    auto values_entry = values_entries[values_idx];

    if (keys_entry.length != values_entry.length) {
      MapVector::EvalMapInvalidReason(MapInvalidReason::NOT_ALIGNED);
    }

    const auto reason = key_checker.CheckRow(row_idx);
    if (reason != MapInvalidReason::VALID) {
      MapVector::EvalMapInvalidReason(reason);
    }
    for (idx_t child_idx = 0; child_idx < keys_entry.length; child_idx++) {
      sel_keys.set_index(offset + child_idx, keys_entry.offset + child_idx);
      sel_values.set_index(offset + child_idx, values_entry.offset + child_idx);
    }

    // keys_entry and values_entry have the same length
    result_entries.WriteValue(list_entry_t(offset, keys_entry.length));
    offset += keys_entry.length;
  }
  D_ASSERT(offset == result_child_size);

  auto& result_key_vector = MapVector::GetKeys(result);
  auto& result_value_vector = MapVector::GetValues(result);

  ListVector::SetListSize(result, offset);
  result_key_vector.Slice(keys_child_vector, sel_keys, offset);
  result_key_vector.Flatten();
  result_value_vector.Slice(values_child_vector, sel_values, offset);
  result_value_vector.Flatten();
  FlatVector::ValidityMutable(ListVector::GetChildMutable(result))
    .Resize(result_child_size);
  result.Verify();
}

ScalarFunctionSet MapFun::GetFunctions() {
  ScalarFunction empty_func(
    {}, LogicalType::MAP(LogicalType::SQLNULL, LogicalType::SQLNULL),
    MapFunction);
  empty_func.SetFallible();

  auto key_type = LogicalType::TEMPLATE("K");
  auto val_type = LogicalType::TEMPLATE("V");
  ScalarFunction value_func({}, LogicalType::MAP(key_type, val_type),
                            MapFunction);
  value_func.GetSignature()
    .AddParameter("keys", LogicalType::LIST(key_type))
    .AddParameter("values", LogicalType::LIST(val_type));
  value_func.SetFallible();
  value_func.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);

  ScalarFunctionSet set;

  set.AddFunction(empty_func);
  set.AddFunction(value_func);

  return set;
}

}  // namespace duckdb
