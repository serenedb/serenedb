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

#include <cstdint>
#include <magic_enum/magic_enum.hpp>
#include <type_traits>

#include "iresearch/types/decimal.hpp"
#include "iresearch/types/hugeint_t.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/powers_of_ten.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/type_util.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb {

template<typename Try>
struct OverflowCheck {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    TR result;
    if (!Try::Operation(left, right, result)) {
      ThrowOverflow(left, right);
    }
    return result;
  }

  template<typename TA, typename TB>
  [[noreturn]] IRS_NO_INLINE static void ThrowOverflow(TA left, TB right) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                    ERR_MSG("Overflow in ", Try::kName, " of ",
                            magic_enum::enum_name(GetTypeId<TA>()), " (",
                            NumericHelper::ToString(left), Try::kSign,
                            NumericHelper::ToString(right), ")!"));
  }
};

template<typename Try>
struct TryDecimal {
  template<typename TA, typename TB, typename TR>
  static inline bool Operation(TA left, TB right, TR& result) {
    if constexpr (DecimalTypes::Contains(GetTypeId<TR>())) {
      constexpr auto kLimit = kPowersOfTen<TR>[DecimalWidth<TR>::max];
      return Try::Operation(left, right, result) && result > -kLimit &&
             result < kLimit;
    } else {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Unimplemented type for the ", Try::kName, " of decimals"));
    }
  }
};

template<typename Try>
struct DecimalOverflowCheck {
  template<typename TA, typename TB, typename TR>
  static inline TR Operation(TA left, TB right) {
    using Shown =
      std::conditional_t<std::is_same_v<TR, hugeint_t>, hugeint_t, int64_t>;
    TR result;
    if (!TryDecimal<Try>::Operation(left, right, result)) {
      Try::ThrowDecimalOverflow(static_cast<Shown>(left),
                                static_cast<Shown>(right));
    }
    return result;
  }
};

}  // namespace duckdb
