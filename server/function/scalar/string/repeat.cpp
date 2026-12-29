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

#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/types/statistics/string.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "iresearch/vector/list.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/string/string_common.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

static constexpr idx_t REPEAT_CHECK_ELEMENTS = 1 << 20;

static void RepeatFunction(DataChunk& args, ExpressionState& state,
                           Vector& result) {
  const auto& str_vector = args.data[0];
  const auto& cnt_vector = args.data[1];

  BinaryExecutor::Execute<string_t, int64_t, string_t>(
    str_vector, cnt_vector, result, [&](const string_t& str, int64_t cnt) {
      auto input_str = str.GetData();
      auto size_str = str.GetSize();
      idx_t copy_count =
        cnt <= 0 || size_str == 0 ? 0 : UnsafeNumericCast<idx_t>(cnt);

      idx_t copy_size;
      if (TryMultiplyOperator::Operation(size_str, copy_count, copy_size)) {
        auto result_str = StringVector::EmptyString(result, copy_size);
        auto result_data = result_str.GetDataWriteable();
        if (copy_size > 0) {
          memcpy(result_data, input_str, size_str);
          FillRepeated(state, result_data, size_str, copy_size);
        }
        result_str.Finalize();
        return result_str;
      } else {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
          ERR_MSG("Cannot create a string of size: '", size_str, "' * '",
                  copy_count, "', the maximum supported string size is: '",
                  string_t::MAX_STRING_SIZE, "'"));
      }
    });
}

static void RepeatListFunction(DataChunk& args, ExpressionState& state,
                               Vector& result) {
  auto& list_vector = args.data[0];
  auto& cnt_vector = args.data[1];
  auto& source_child = ListVector::GetChildMutable(list_vector);
  auto count = args.size();

  auto list_entries = list_vector.Values<list_entry_t>();
  auto cnt_entries = cnt_vector.Values<int64_t>();

  auto result_writer = FlatVector::Writer<list_entry_t>(result, count);
  idx_t appended = 0;
  for (idx_t i = 0; i < count; i++) {
    auto list_entry = list_entries[i];
    auto cnt_entry = cnt_entries[i];
    if (!list_entry.IsValid() || !cnt_entry.IsValid()) {
      result_writer.WriteNull();
      continue;
    }
    const auto& list_input = list_entry.GetValue();
    const auto cnt = cnt_entry.GetValue();
    const idx_t copy_count =
      cnt <= 0 || list_input.length == 0 ? 0 : UnsafeNumericCast<idx_t>(cnt);
    idx_t result_length;
    if (!TryMultiplyOperator::Operation(list_input.length, copy_count,
                                        result_length)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
        ERR_MSG("Cannot create a list of size: '", list_input.length, "' * '",
                copy_count, "', the result is too large"));
    }
    // reserve the worst-case child capacity up front so an absurd target
    // size fails before we enter a 10^N-iteration Append loop
    ListVector::Reserve(result,
                        ListVector::GetListSize(result) + result_length);
    auto list = result_writer.WriteDynamicList();
    for (idx_t j = 0; j < copy_count; j++) {
      list.Append(source_child, *FlatVector::IncrementalSelectionVector(),
                  list_input.offset, list_input.length);
      appended += list_input.length;
      if (appended >= REPEAT_CHECK_ELEMENTS) {
        state.InterruptCheck();
        appended = 0;
      }
    }
  }
  result.Verify();
}

static std::unique_ptr<BaseStatistics> RepeatStringStats(
  ClientContext&, FunctionStatisticsInput& input) {
  auto& children = input.expr.GetChildren();
  if (children[1]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT ||
      !StringStats::HasMaxStringLength(input.child_stats[0])) {
    return nullptr;
  }
  auto& count_value =
    downCast<BoundConstantExpression>(*children[1]).GetValue();
  if (count_value.IsNull()) {
    return nullptr;
  }
  auto count = count_value.GetValue<int64_t>();
  auto input_size = StringStats::MaxStringLength(input.child_stats[0]);
  uint64_t result_size = 0;
  if (count > 0 &&
      !TryMultiplyOperator::Operation<uint64_t, uint64_t, uint64_t>(
        input_size, NumericCast<uint64_t>(count), result_size)) {
    return nullptr;
  }
  if (result_size > string_t::MAX_STRING_SIZE ||
      result_size > std::numeric_limits<uint32_t>::max()) {
    return nullptr;
  }
  auto result = StringStats::CreateUnknown(input.expr.GetReturnType());
  StringStats::SetMaxStringLength(result, NumericCast<uint32_t>(result_size));
  result.CopyValidity(input.child_stats[0]);
  if (input.child_stats[1].CanHaveNull()) {
    result.Set(StatsInfo::CAN_HAVE_NULL_VALUES);
  }
  if (!input.child_stats[1].CanHaveNoNull()) {
    result.Set(StatsInfo::CANNOT_HAVE_VALID_VALUES);
  }
  input.expr.FunctionMutable().SetErrorMode(FunctionErrors::CANNOT_ERROR);
  return result.ToUnique();
}

ScalarFunctionSet RepeatFun::GetFunctions() {
  ScalarFunctionSet repeat;

  ScalarFunction string_fun({}, LogicalType::VARCHAR, RepeatFunction, nullptr,
                            RepeatStringStats);
  string_fun.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("count", LogicalType::BIGINT);
  repeat.AddFunction(string_fun);

  ScalarFunction blob_fun({}, LogicalType::BLOB, RepeatFunction, nullptr,
                          RepeatStringStats);
  blob_fun.GetSignature()
    .AddParameter("blob", LogicalType::BLOB)
    .AddParameter("count", LogicalType::BIGINT);
  repeat.AddFunction(blob_fun);

  ScalarFunction list_fun({}, LogicalType::LIST(LogicalType::TEMPLATE("T")),
                          RepeatListFunction);
  list_fun.GetSignature()
    .AddParameter("list", LogicalType::LIST(LogicalType::TEMPLATE("T")))
    .AddParameter("count", LogicalType::BIGINT);
  repeat.AddFunction(list_fun);

  repeat.SetFallible();
  return repeat;
}

}  // namespace duckdb
