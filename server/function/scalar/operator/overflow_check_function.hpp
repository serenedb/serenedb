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

#include <type_traits>

#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/operator/multiply.hpp"
#include "iresearch/types/operator/subtract.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/function/integer_overflow_mode.hpp"
#include "server/function/scalar/operator/negate.hpp"
#include "server/function/scalar_function.hpp"

namespace duckdb {

struct AddWrappingOperator {
  template<typename T>
  static inline T Operation(T left, T right, bool& overflow) {
    if constexpr (std::is_same_v<T, hugeint_t>) {
      const auto result = left + right;
      overflow |=
        ((left.upper ^ result.upper) & (right.upper ^ result.upper)) < 0;
      return result;
    } else if constexpr (std::is_same_v<T, uhugeint_t>) {
      const auto result = left + right;
      overflow |= result < left;
      return result;
    } else {
      using UNSIGNED = std::make_unsigned_t<T>;
      auto result = static_cast<T>(static_cast<UNSIGNED>(left) +
                                   static_cast<UNSIGNED>(right));
      if constexpr (std::is_signed_v<T>) {
        overflow |= ((left ^ result) & (right ^ result)) < 0;
      } else {
        overflow |= result < left;
      }
      return result;
    }
  }

  template<typename T>
  static inline T DenseOperation(T left, T right, bool& overflow) {
    return Operation(left, right, overflow);
  }
};

struct SubtractWrappingOperator {
  template<typename T>
  static inline T Operation(T left, T right, bool& overflow) {
    if constexpr (std::is_same_v<T, hugeint_t>) {
      const auto result = left - right;
      overflow |=
        ((left.upper ^ right.upper) & (left.upper ^ result.upper)) < 0;
      return result;
    } else if constexpr (std::is_same_v<T, uhugeint_t>) {
      overflow |= left < right;
      return left - right;
    } else {
      using UNSIGNED = std::make_unsigned_t<T>;
      auto result = static_cast<T>(static_cast<UNSIGNED>(left) -
                                   static_cast<UNSIGNED>(right));
      if constexpr (std::is_signed_v<T>) {
        overflow |= ((left ^ right) & (left ^ result)) < 0;
      } else {
        overflow |= left < right;
      }
      return result;
    }
  }

  template<typename T>
  static inline T DenseOperation(T left, T right, bool& overflow) {
    return Operation(left, right, overflow);
  }
};

struct MultiplyWrappingOperator {
  template<typename T>
  static inline T Operation(T left, T right, bool& overflow) {
    T result;
    if constexpr (std::is_same_v<T, hugeint_t> ||
                  std::is_same_v<T, uhugeint_t>) {
      if (!TryMultiplyOperator::Operation(left, right, result)) {
        overflow = true;
        result = left * right;
      }
    } else {
#if (__GNUC__ >= 5) || defined(__clang__)
      overflow |= __builtin_mul_overflow(left, right, &result);
#else
      overflow |= !TryMultiplyOperator::Operation(left, right, result);
#endif
    }
    return result;
  }

  template<typename T>
  static inline T DenseOperation(T left, T right, bool& overflow) {
    if constexpr (std::is_signed_v<T> && sizeof(T) <= sizeof(int32_t)) {
      using WIDE =
        std::conditional_t<sizeof(T) == sizeof(int32_t), int64_t, int32_t>;
      auto product = static_cast<WIDE>(left) * static_cast<WIDE>(right);
      auto result = static_cast<T>(product);
      overflow |= static_cast<WIDE>(result) != product;
      return result;
    } else {
      return Operation(left, right, overflow);
    }
  }
};

struct NegateWrappingOperator {
  template<typename T>
  static inline T Operation(T input, bool& overflow) {
    return SubtractWrappingOperator::Operation(T(0), input, overflow);
  }
};

template<typename CHECKED_OP>
struct WrappingOperator;

template<>
struct WrappingOperator<AddOperatorOverflowCheck> {
  using type = AddWrappingOperator;
};

template<>
struct WrappingOperator<SubtractOperatorOverflowCheck> {
  using type = SubtractWrappingOperator;
};

template<>
struct WrappingOperator<MultiplyOperatorOverflowCheck> {
  using type = MultiplyWrappingOperator;
};

template<typename T, typename WRAPPING_OP, bool LEFT_CONSTANT,
         bool RIGHT_CONSTANT>
bool OverflowCheckFlatLoop(const T* IRS_RESTRICT left_data,
                           const T* IRS_RESTRICT right_data,
                           T* IRS_RESTRICT result_data,
                           const ValidityMask& mask, idx_t count) {
  bool overflow = false;
  auto compute_row = [&](idx_t row) {
    result_data[row] = WRAPPING_OP::DenseOperation(
      left_data[LEFT_CONSTANT ? 0 : row], right_data[RIGHT_CONSTANT ? 0 : row],
      overflow);
  };
  if (!mask.CanHaveNull()) {
    for (idx_t row = 0; row < count; row++) {
      compute_row(row);
    }
    return overflow;
  }
  idx_t row = 0;
  auto entry_count = ValidityMask::EntryCount(count);
  for (idx_t entry_idx = 0; entry_idx < entry_count; entry_idx++) {
    auto validity_entry = mask.GetValidityEntry(entry_idx);
    auto entry_start = row;
    auto entry_end =
      std::min<idx_t>(entry_start + ValidityMask::BITS_PER_VALUE, count);
    if (ValidityMask::AllValid(validity_entry)) {
      for (; row < entry_end; row++) {
        compute_row(row);
      }
    } else if (ValidityMask::NoneValid(validity_entry)) {
      row = entry_end;
    } else {
      for (; row < entry_end; row++) {
        if (ValidityMask::RowIsValid(validity_entry, row - entry_start)) {
          compute_row(row);
        }
      }
    }
  }
  return overflow;
}

inline bool IsFlatOrNonNullConstant(const Vector& input) {
  switch (input.GetVectorType()) {
    case VectorType::FLAT_VECTOR:
      return true;
    case VectorType::CONSTANT_VECTOR:
      return !ConstantVector::IsNull(input);
    default:
      return false;
  }
}

template<typename T, typename WRAPPING_OP>
bool TryOverflowCheckFlat(const Vector& left, const Vector& right,
                          Vector& result, idx_t count, bool& overflow) {
  if (!IsFlatOrNonNullConstant(left) || !IsFlatOrNonNullConstant(right)) {
    return false;
  }
  auto left_constant = left.GetVectorType() == VectorType::CONSTANT_VECTOR;
  auto right_constant = right.GetVectorType() == VectorType::CONSTANT_VECTOR;
  if (left_constant && right_constant) {
    return false;
  }

  result.SetVectorType(VectorType::FLAT_VECTOR);
  if (result.size() != count) {
    FlatVector::SetSize(result, count);
  }
  auto& mask = FlatVector::ValidityMutable(result);
  mask.Reset(count);
  if (!left_constant) {
    mask.Combine(FlatVector::Validity(left), count);
  }
  if (!right_constant) {
    mask.Combine(FlatVector::Validity(right), count);
  }

  auto left_data = left_constant ? ConstantVector::GetData<T>(left)
                                 : FlatVector::GetData<T>(left);
  auto right_data = right_constant ? ConstantVector::GetData<T>(right)
                                   : FlatVector::GetData<T>(right);
  auto result_data = FlatVector::GetDataMutable<T>(result);
  if (left_constant) {
    overflow = OverflowCheckFlatLoop<T, WRAPPING_OP, true, false>(
      left_data, right_data, result_data, mask, count);
  } else if (right_constant) {
    overflow = OverflowCheckFlatLoop<T, WRAPPING_OP, false, true>(
      left_data, right_data, result_data, mask, count);
  } else {
    overflow = OverflowCheckFlatLoop<T, WRAPPING_OP, false, false>(
      left_data, right_data, result_data, mask, count);
  }
  return true;
}

template<typename T>
bool TryNegateFlat(const Vector& input, Vector& result, idx_t count,
                   bool& overflow) {
  if (input.GetVectorType() != VectorType::FLAT_VECTOR) {
    return false;
  }
  result.SetVectorType(VectorType::FLAT_VECTOR);
  if (result.size() != count) {
    FlatVector::SetSize(result, count);
  }
  auto& mask = FlatVector::ValidityMutable(result);
  mask.Reset(count);
  mask.Combine(FlatVector::Validity(input), count);

  const T zero(0);
  overflow = OverflowCheckFlatLoop<T, SubtractWrappingOperator, true, false>(
    &zero, FlatVector::GetData<T>(input), FlatVector::GetDataMutable<T>(result),
    mask, count);
  return true;
}

template<typename T, typename CHECKED_OP, IntegerOverflowMode MODE>
void OverflowCheckFunction(DataChunk& input, ExpressionState& state,
                           Vector& result) {
  bool overflow = false;
  if constexpr (std::is_same_v<CHECKED_OP, NegateOperator>) {
    D_ASSERT(input.ColumnCount() == 1);
    const auto flat =
      TryNegateFlat<T>(input.data[0], result, input.size(), overflow);
    if constexpr (MODE == IntegerOverflowMode::ERROR) {
      if (!flat || overflow) {
        UnaryExecutor::Execute<T, T, NegateOperator>(input.data[0], result);
      }
    } else if (!flat) {
      UnaryExecutor::Execute<T, T>(input.data[0], result, [](T value) {
        bool ignored = false;
        return NegateWrappingOperator::Operation(value, ignored);
      });
    }
  } else {
    D_ASSERT(input.ColumnCount() == 2);
    using WRAPPING_OP = typename WrappingOperator<CHECKED_OP>::type;
    if (!TryOverflowCheckFlat<T, WRAPPING_OP>(input.data[0], input.data[1],
                                              result, input.size(), overflow)) {
      BinaryExecutor::Execute<T, T, T>(
        input.data[0], input.data[1], result, [&overflow](T left, T right) {
          return WRAPPING_OP::Operation(left, right, overflow);
        });
    }
    if constexpr (MODE == IntegerOverflowMode::ERROR) {
      if (overflow) {
        BinaryExecutor::ExecuteStandard<T, T, T, CHECKED_OP>(
          input.data[0], input.data[1], result);
      }
    }
  }
}

template<typename CHECKED_OP, IntegerOverflowMode MODE>
scalar_function_t GetOverflowCheckFunction(PhysicalType type) {
  switch (type) {
    case PhysicalType::INT8:
      return &OverflowCheckFunction<int8_t, CHECKED_OP, MODE>;
    case PhysicalType::INT16:
      return &OverflowCheckFunction<int16_t, CHECKED_OP, MODE>;
    case PhysicalType::INT32:
      return &OverflowCheckFunction<int32_t, CHECKED_OP, MODE>;
    case PhysicalType::INT64:
      return &OverflowCheckFunction<int64_t, CHECKED_OP, MODE>;
    case PhysicalType::UINT8:
      return &OverflowCheckFunction<uint8_t, CHECKED_OP, MODE>;
    case PhysicalType::UINT16:
      return &OverflowCheckFunction<uint16_t, CHECKED_OP, MODE>;
    case PhysicalType::UINT32:
      return &OverflowCheckFunction<uint32_t, CHECKED_OP, MODE>;
    case PhysicalType::UINT64:
      return &OverflowCheckFunction<uint64_t, CHECKED_OP, MODE>;
    case PhysicalType::INT128:
      return &OverflowCheckFunction<hugeint_t, CHECKED_OP, MODE>;
    case PhysicalType::UINT128:
      return &OverflowCheckFunction<uhugeint_t, CHECKED_OP, MODE>;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Unimplemented type for GetOverflowCheckFunction: ",
                magic_enum::enum_name(type)));
  }
}

}  // namespace duckdb
