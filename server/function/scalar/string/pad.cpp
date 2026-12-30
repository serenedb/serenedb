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

#include <algorithm>
#include <utility>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "iresearch/vector/executor/ternary.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/string/string_common.hpp"

namespace duckdb {

static idx_t PaddingByteCount(const idx_t len, const string_t& pad) {
  //  Count the bytes InsertPadding will write
  auto data = pad.GetData();
  auto size = pad.GetSize();
  if (len == 0 || size == 0) {
    return 0;
  }
  auto pad_chars =
    Utf8PrefixCount(std::numeric_limits<idx_t>::max(), data, size).second;
  auto remainder = Utf8PrefixCount(len % pad_chars, data, size).first;
  return (len / pad_chars) * size + remainder;
}

template<bool LEFT>
static string_t PadString(ExpressionState& state, Vector& result,
                          const string_t& str, const idx_t len,
                          const string_t& pad) {
  const char* name = LEFT ? "LPAD" : "RPAD";
  auto data_str = str.GetData();
  auto written = Utf8PrefixCount(len, data_str, str.GetSize());
  auto padding_chars = len - written.second;
  auto padding_size = PaddingByteCount(padding_chars, pad);
  auto result_size = written.first + padding_size;
  if (result_size > string_t::MAX_STRING_SIZE) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
      ERR_MSG("Cannot create a string of size: '", result_size, "' in ", name,
              ", the maximum supported string size is: '",
              string_t::MAX_STRING_SIZE, "'"));
  }
  auto target = StringVector::EmptyString(result, result_size);
  auto target_data = target.GetDataWriteable();
  auto padding_data = LEFT ? target_data : target_data + written.first;
  memcpy(LEFT ? target_data + padding_size : target_data, data_str,
         written.first);
  if (padding_size > 0) {
    memcpy(padding_data, pad.GetData(),
           std::min<idx_t>(pad.GetSize(), padding_size));
    FillRepeated(state, padding_data, pad.GetSize(), padding_size);
  }
  target.Finalize();
  return target;
}

static idx_t PadLength(int32_t count) {
  return UnsafeNumericCast<idx_t>(std::max<int32_t>(count, 0));
}

template<bool LEFT>
static void PadFunction(DataChunk& args, ExpressionState& state,
                        Vector& result) {
  if (args.ColumnCount() == 2) {
    BinaryExecutor::Execute<string_t, int32_t, string_t>(
      args.data[0], args.data[1], result,
      [&](const string_t& str, int32_t count) {
        return PadString<LEFT>(state, result, str, PadLength(count),
                               string_t(" ", 1));
      });
    return;
  }
  TernaryExecutor::Execute<string_t, int32_t, string_t, string_t>(
    args.data[0], args.data[1], args.data[2], result,
    [&](const string_t& str, int32_t count, const string_t& pad) {
      return PadString<LEFT>(state, result, str, PadLength(count), pad);
    });
}

template<bool LEFT>
static ScalarFunctionSet PadFunctions() {
  ScalarFunction func({}, LogicalType::VARCHAR, PadFunction<LEFT>);
  func.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("count", LogicalType::INTEGER);
  func.SetFallible();
  ScalarFunctionSet set;
  set.AddFunction(func);
  func.GetSignature().AddParameter("character", LogicalType::VARCHAR);
  set.AddFunction(func);
  return set;
}

ScalarFunctionSet LpadFun::GetFunctions() { return PadFunctions<true>(); }

ScalarFunctionSet RpadFun::GetFunctions() { return PadFunctions<false>(); }

}  // namespace duckdb
