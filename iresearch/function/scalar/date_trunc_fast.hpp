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

#pragma once

#include "iresearch/common/enums/date_part_specifier.hpp"
#include "iresearch/common/operator/date_trunc_operators.hpp"
#include "iresearch/common/vector_operations/unary_executor.hpp"
#include "iresearch/function/scalar_function.hpp"

namespace duckdb {

struct DateTruncFast {
  template<typename TA, typename TR, typename OP>
  struct FiniteOperator {
    template<typename INPUT_TYPE, typename RESULT_TYPE>
    static inline RESULT_TYPE Operation(INPUT_TYPE input) {
      if constexpr (std::is_same_v<INPUT_TYPE, timestamp_t>) {
        if (DateTrunc::IsFiniteAfterFirstDay(input)) [[likely]] {
          return OP::template Operation<INPUT_TYPE, RESULT_TYPE>(input);
        }
      }
      if (!Value::IsFinite(input)) [[unlikely]] {
        return Cast::template Operation<INPUT_TYPE, RESULT_TYPE>(input);
      }
      return OP::template Operation<INPUT_TYPE, RESULT_TYPE>(input);
    }
  };

  template<typename TA, typename TR, typename OP>
  static void Function(DataChunk& args, ExpressionState& state,
                       Vector& result) {
    UnaryExecutor::Execute<TA, TR, FiniteOperator<TA, TR, OP>>(
      args.data[1], result, args.size());
  }

  template<typename TA, typename TR>
  static scalar_function_t Callback(DatePartSpecifier part) {
    return DateTrunc::Dispatch(part, [](auto op) -> scalar_function_t {
      return Function<TA, TR, decltype(op)>;
    });
  }
};

}  // namespace duckdb
