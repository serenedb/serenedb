////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <absl/base/internal/endian.h>
#include <absl/strings/escaping.h>

#include <bit>

#include "iresearch/common/vector_operations/unary_executor.hpp"
#include "iresearch/core_functions/scalar/string_functions.hpp"

namespace duckdb {

template<typename T>
static void LowercaseHexFunction(DataChunk& args, ExpressionState& state,
                                 Vector& result) {
  UnaryExecutor::Execute<T, string_t>(
    args.data[0], result, args.size(), [&](T value) {
      using UNSIGNED = typename std::make_unsigned<T>::type;
      const auto bits = static_cast<uint64_t>(static_cast<UNSIGNED>(value));
      unsigned char bytes[8];
      absl::big_endian::Store64(bytes, bits);
      char buffer[16];
      absl::BytesToHexStringInternal(bytes, buffer, sizeof(bytes));
      const idx_t digits = std::max<idx_t>((std::bit_width(bits) + 3) / 4, 1);
      return StringVector::AddString(result, buffer + 16 - digits, digits);
    });
}

ScalarFunctionSet ToHexFun::GetFunctions() {
  ScalarFunctionSet to_hex;
  auto hex = HexFun::GetFunctions();
  for (auto& function : hex.functions) {
    if (function->GetSignature().GetParameter(0).GetType() !=
        LogicalType::BIGINT) {
      to_hex.AddFunction(function);
    }
  }

  ScalarFunction integer_fun({}, LogicalType::VARCHAR,
                             LowercaseHexFunction<int32_t>);
  integer_fun.GetSignature().AddParameter("value", LogicalType::INTEGER);
  to_hex.AddFunction(integer_fun);

  ScalarFunction bigint_fun({}, LogicalType::VARCHAR,
                            LowercaseHexFunction<int64_t>);
  bigint_fun.GetSignature().AddParameter("value", LogicalType::BIGINT);
  to_hex.AddFunction(bigint_fun);

  return to_hex;
}

}  // namespace duckdb
