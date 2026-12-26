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

#include "iresearch/common/string_util.hpp"
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/core_functions/scalar/string_functions.hpp"

namespace duckdb {

template<int64_t MULTIPLIER>
static void FormatBytesFunction(DataChunk& args, ExpressionState& state,
                                Vector& result) {
  auto& heap = StringVector::GetStringHeap(result);
  UnaryExecutor::Execute<int64_t, string_t>(
    args.data[0], result, [&](int64_t bytes) {
      bool is_negative = bytes < 0;
      idx_t unsigned_bytes;
      if (bytes < 0) {
        if (bytes == std::numeric_limits<int64_t>::min()) {
          unsigned_bytes = idx_t(std::numeric_limits<int64_t>::max()) + 1;
        } else {
          unsigned_bytes = idx_t(-bytes);
        }
      } else {
        unsigned_bytes = idx_t(bytes);
      }
      return heap.AddString(
        (is_negative ? "-" : "") +
        StringUtil::BytesToHumanReadableString(unsigned_bytes, MULTIPLIER));
    });
}

ScalarFunction FormatBytesFun::GetFunction() {
  ScalarFunction fun({}, LogicalType::VARCHAR, FormatBytesFunction<1024>);
  fun.GetSignature().AddParameter("integer", LogicalType::BIGINT);
  return fun;
}

ScalarFunction FormatreadabledecimalsizeFun::GetFunction() {
  ScalarFunction fun({}, LogicalType::VARCHAR, FormatBytesFunction<1000>);
  fun.GetSignature().AddParameter("integer", LogicalType::BIGINT);
  return fun;
}

}  // namespace duckdb
