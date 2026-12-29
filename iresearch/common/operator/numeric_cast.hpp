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

#pragma once

#include <cmath>
#include <limits>
#include <type_traits>
#include <utility>

#include "iresearch/common/types/bit.hpp"
#include "iresearch/common/types/cast_rows.hpp"
#include "iresearch/common/types/hugeint.hpp"
#include "iresearch/common/types/string_heap.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/types/uhugeint.hpp"

namespace duckdb {

struct NumericTryCastToBit {
  template<typename SRC>
  static inline string_t Operation(SRC input, StringHeap& heap) {
    string_t result = heap.EmptyString(sizeof(SRC) + 1);
    Bit::NumericToBit(input, result);
    return result;
  }
};

struct NumericTryCast {
  template<typename SRC, typename DST>
  static bool Operation(SRC input, DST& result) {
    if constexpr (std::is_same_v<SRC, DST> || std::is_same_v<SRC, bool> ||
                  std::is_same_v<DST, bool>) {
      result = static_cast<DST>(input);
      return true;
    } else if constexpr (std::is_same_v<SRC, hugeint_t>) {
      return Hugeint::TryCast(input, result);
    } else if constexpr (std::is_same_v<SRC, uhugeint_t>) {
      return Uhugeint::TryCast(input, result);
    } else if constexpr (std::is_floating_point_v<SRC>) {
      return FromFloatingPoint(input, result);
    } else if constexpr (std::is_same_v<DST, hugeint_t>) {
      return Hugeint::TryConvert(input, result);
    } else if constexpr (std::is_same_v<DST, uhugeint_t>) {
      return Uhugeint::TryConvert(input, result);
    } else {
      if constexpr (std::is_integral_v<DST>) {
        if (!std::in_range<DST>(input)) {
          return false;
        }
      }
      result = static_cast<DST>(input);
      return true;
    }
  }

  template<typename SRC, typename DST>
  static bool Batch(const SRC* input, idx_t count, DST* result)
    requires requires { irs::casts::ConvertRows(input, count, result); }
  {
    return irs::casts::ConvertRows(input, count, result);
  }

 private:
  template<typename SRC, typename DST>
  static bool FromFloatingPoint(SRC input, DST& result) {
    if constexpr (std::is_floating_point_v<DST>) {
      result = static_cast<DST>(input);
      return sizeof(DST) > sizeof(SRC) || std::isfinite(result) ||
             !std::isfinite(input);
    } else {
      // PG FLOAT => INT casts use statistical rounding, and it is the ROUNDED
      // value that has to fit the destination: 127.6 rounds to 128, which no
      // TINYINT can hold, while -128.4 rounds to -128, which it can. Range
      // checking before rounding gets both of those wrong.
      const auto rounded = std::nearbyint(input);
      if constexpr (std::is_same_v<DST, hugeint_t>) {
        return Hugeint::TryConvert(rounded, result);
      } else if constexpr (std::is_same_v<DST, uhugeint_t>) {
        return Uhugeint::TryConvert(rounded, result);
      } else {
        constexpr auto MINIMUM =
          static_cast<SRC>(std::numeric_limits<DST>::min());
        constexpr auto LIMIT =
          static_cast<SRC>(DST(1) << (std::numeric_limits<DST>::digits - 1)) *
          2;
        if (!(rounded >= MINIMUM && rounded < LIMIT)) {
          return false;
        }
        result = static_cast<DST>(rounded);
        return true;
      }
    }
  }
};

}  // namespace duckdb
