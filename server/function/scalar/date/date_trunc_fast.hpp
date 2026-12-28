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

#include <absl/functional/overload.h>

#include <optional>

#include "iresearch/types/date_part_specifier.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/date_trunc.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "server/function/scalar/date/bucket_batch.hpp"
#include "server/function/scalar_function.hpp"

namespace duckdb {

struct DateTruncFast {
  template<typename TA, typename TR>
  static void Execute(DatePartSpecifier part, const Vector& input,
                      Vector& result, idx_t count) {
    DateTruncUnit unit;
    const BucketStartBatch batch(
      DateTrunc::TryGetUnit(part, unit) ? std::optional(unit) : std::nullopt);
    DateTrunc::Dispatch(part, [&](auto op) {
      const auto truncate = [](TA value) {
        return Value::IsFinite(value)
                 ? decltype(op)::template Operation<TA, TR>(value)
                 : Cast::template Operation<TA, TR>(value);
      };
      UnaryExecutor::Execute<TA, TR>(input, result, count,
                                     absl::Overload{truncate, batch});
    });
  }

  template<typename TA, typename TR>
  static scalar_function_t Callback(DatePartSpecifier part) {
    return [part](DataChunk& args, ExpressionState&, Vector& result) {
      Execute<TA, TR>(part, args.data[1], result, args.size());
    };
  }
};

}  // namespace duckdb
