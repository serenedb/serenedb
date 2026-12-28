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

#include <cstring>
#include <type_traits>

#include "iresearch/common/helper.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/hugeint.hpp"
#include "iresearch/common/types/interval.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/utils/shared.hpp"

namespace duckdb {

template<typename T>
inline constexpr bool IS_WIDE_INTEGER =
  std::is_same_v<T, hugeint_t> || std::is_same_v<T, uhugeint_t>;

template<typename T>
inline constexpr bool COMPARES_ANY_BITS =
  std::is_arithmetic_v<T> || IS_WIDE_INTEGER<T>;

template<typename T>
struct IntegerHalves {
  explicit IntegerHalves(const T& value)
    : lower(value.lower), upper(value.upper) {}

  bool operator==(const IntegerHalves& other) const {
    return ((lower ^ other.lower) |
            (uint64_t(upper) ^ uint64_t(other.upper))) == 0;
  }
  bool operator>(const IntegerHalves& other) const {
    return (upper > other.upper) |
           ((upper == other.upper) & (lower > other.lower));
  }

  uint64_t lower;
  decltype(T::upper) upper;
};

template<typename OP, typename T>
IRS_FORCE_INLINE bool CompareInLoop(const T& left, const T& right) {
  if constexpr (IS_WIDE_INTEGER<T>) {
    return OP::Operation(IntegerHalves(left), IntegerHalves(right));
  } else {
    return OP::template Operation<T>(left, right);
  }
}

//===--------------------------------------------------------------------===//
// Comparison Operations
//===--------------------------------------------------------------------===//
struct Equals {
  template<typename T>
  static inline bool Operation(const T& left, const T& right) {
    if constexpr (std::is_floating_point_v<T>) {
      return (left == right) | ((left != left) & (right != right));
    } else {
      return left == right;
    }
  }
};
struct NotEquals {
  template<typename T>
  static inline bool Operation(const T& left, const T& right) {
    return !Equals::Operation(left, right);
  }
};

struct GreaterThan {
  template<typename T>
  static inline bool Operation(const T& left, const T& right) {
    if constexpr (std::is_floating_point_v<T>) {
      return (right == right) & !(right >= left);
    } else {
      return left > right;
    }
  }
};

struct GreaterThanEquals {
  template<typename T>
  static inline bool Operation(const T& left, const T& right) {
    return !GreaterThan::Operation(right, left);
  }
};

struct LessThan {
  template<typename T>
  static inline bool Operation(const T& left, const T& right) {
    return GreaterThan::Operation(right, left);
  }
};

struct LessThanEquals {
  template<typename T>
  static inline bool Operation(const T& left, const T& right) {
    return !GreaterThan::Operation(left, right);
  }
};

struct Comparator {
  static constexpr int8_t LEFT_IS_GREATER = 1;
  static constexpr int8_t RIGHT_IS_GREATER = -1;
  static constexpr int8_t VALUES_ARE_EQUAL = 0;

  template<typename T>
  static inline int8_t Operation(const T& left, const T& right) {
    if (GreaterThan::Operation(left, right)) {
      return LEFT_IS_GREATER;
    }
    if (GreaterThan::Operation(right, left)) {
      return RIGHT_IS_GREATER;
    }
    return VALUES_ARE_EQUAL;
  }
};

template<>
inline int8_t Comparator::Operation(const string_t& left,
                                    const string_t& right) {
  return string_t::StringComparisonOperators::Compare(left, right);
}

// Distinct semantics are from Postgres record sorting. NULL = NULL and not-NULL
// < NULL Deferring to the non-distinct operations removes the need for further
// specialisation.
// TODO: To reverse the semantics, swap left_null and right_null for comparisons
struct DistinctFrom {
  template<typename T>
  static inline bool Operation(const T& left, const T& right, bool left_null,
                               bool right_null) {
    if (left_null || right_null) {
      return left_null != right_null;
    }
    return NotEquals::Operation(left, right);
  }
};

struct NotDistinctFrom {
  template<typename T>
  static inline bool Operation(const T& left, const T& right, bool left_null,
                               bool right_null) {
    return !DistinctFrom::Operation(left, right, left_null, right_null);
  }
};

struct DistinctGreaterThan {
  template<typename T>
  static inline bool Operation(const T& left, const T& right, bool left_null,
                               bool right_null) {
    if (left_null || right_null) {
      return !right_null;
    }
    return GreaterThan::Operation(left, right);
  }
};

struct DistinctGreaterThanNullsFirst {
  template<typename T>
  static inline bool Operation(const T& left, const T& right, bool left_null,
                               bool right_null) {
    return DistinctGreaterThan::Operation(left, right, right_null, left_null);
  }
};

struct DistinctGreaterThanEquals {
  template<typename T>
  static inline bool Operation(const T& left, const T& right, bool left_null,
                               bool right_null) {
    return !DistinctGreaterThan::Operation(right, left, right_null, left_null);
  }
};

struct DistinctLessThan {
  template<typename T>
  static inline bool Operation(const T& left, const T& right, bool left_null,
                               bool right_null) {
    return DistinctGreaterThan::Operation(right, left, right_null, left_null);
  }
};

struct DistinctLessThanNullsFirst {
  template<typename T>
  static inline bool Operation(const T& left, const T& right, bool left_null,
                               bool right_null) {
    return DistinctGreaterThan::Operation(right, left, left_null, right_null);
  }
};

struct DistinctLessThanEquals {
  template<typename T>
  static inline bool Operation(const T& left, const T& right, bool left_null,
                               bool right_null) {
    return !DistinctGreaterThan::Operation(left, right, left_null, right_null);
  }
};

struct DistinctComparator {
  template<typename T>
  static inline int8_t Operation(const T& left, const T& right, bool left_null,
                                 bool right_null) {
    if (left_null || right_null) [[unlikely]] {
      if (left_null && right_null) {
        return 0;
      }
      // NULLS LAST: NULL is greater than any non-NULL value
      return left_null ? 1 : -1;
    }
    return Comparator::Operation<T>(left, right);
  }
};

struct DistinctComparatorNullsFirst {
  template<typename T>
  static inline int8_t Operation(const T& left, const T& right, bool left_null,
                                 bool right_null) {
    if (left_null || right_null) [[unlikely]] {
      if (left_null && right_null) {
        return 0;
      }
      // NULLS FIRST: NULL is smaller than any non-NULL value
      return left_null ? -1 : 1;
    }
    return Comparator::Operation<T>(left, right);
  }
};

//===--------------------------------------------------------------------===//
// Comparison Operator Wrappers (so (Not)DistinctFrom have the same API)
//===--------------------------------------------------------------------===//
template<typename OP>
struct ComparisonOperationWrapper {
  static constexpr const bool COMPARE_NULL = false;

  template<typename T>
  static inline bool Operation(const T& left, const T& right, bool left_null,
                               bool right_null) {
    if (right_null || left_null) {
      return false;
    }
    return OP::template Operation<T>(left, right);
  }
};

template<>
struct ComparisonOperationWrapper<DistinctFrom> {
  static constexpr const bool COMPARE_NULL = true;

  template<typename T>
  static inline bool Operation(const T& left, const T& right, bool left_null,
                               bool right_null) {
    return DistinctFrom::template Operation<T>(left, right, left_null,
                                               right_null);
  }
};

template<>
struct ComparisonOperationWrapper<NotDistinctFrom> {
  static constexpr const bool COMPARE_NULL = true;

  template<typename T>
  static inline bool Operation(const T& left, const T& right, bool left_null,
                               bool right_null) {
    return NotDistinctFrom::template Operation<T>(left, right, left_null,
                                                  right_null);
  }
};

//===--------------------------------------------------------------------===//
// Specialized Boolean Comparison Operators
//===--------------------------------------------------------------------===//
template<>
inline bool GreaterThan::Operation(const bool& left, const bool& right) {
  return !right && left;
}
//===--------------------------------------------------------------------===//
// Specialized String Comparison Operations
//===--------------------------------------------------------------------===//
template<>
inline bool Equals::Operation(const string_t& left, const string_t& right) {
  return left == right;
}

template<>
inline bool GreaterThan::Operation(const string_t& left,
                                   const string_t& right) {
  return left > right;
}

//===--------------------------------------------------------------------===//
// Specialized Interval Comparison Operators
//===--------------------------------------------------------------------===//
template<>
inline bool Equals::Operation(const interval_t& left, const interval_t& right) {
  return Interval::Equals(left, right);
}
template<>
inline bool GreaterThan::Operation(const interval_t& left,
                                   const interval_t& right) {
  return Interval::GreaterThan(left, right);
}

}  // namespace duckdb
