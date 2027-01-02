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

// This file contains the implementation of the boolean
// operations AND OR !

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/operations/operations.hpp"

namespace duckdb {
namespace {

//===--------------------------------------------------------------------===//
// AND/OR
//===--------------------------------------------------------------------===//
template<typename OP>
void TemplatedBooleanNullmask(const Vector& left, const Vector& right,
                              Vector& result) {
  const bool left_is_const =
    left.GetVectorType() == VectorType::CONSTANT_VECTOR;
  const bool right_is_const =
    right.GetVectorType() == VectorType::CONSTANT_VECTOR;
  if (!left_is_const && !right_is_const && left.size() != right.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Mismatch in input vector sizes for ", OP::kName, " - left has ",
              left.size(), " rows but right has ", right.size()));
  }
  const auto count = left_is_const ? right.size() : left.size();
  D_ASSERT(left.GetType().id() == LogicalTypeId::BOOLEAN &&
           right.GetType().id() == LogicalTypeId::BOOLEAN &&
           result.GetType().id() == LogicalTypeId::BOOLEAN);

  if (left_is_const && right_is_const) {
    // operation on two constants, result is constant vector
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
    FlatVector::SetSize(result, count);
    auto ldata = ConstantVector::GetData<uint8_t>(left);
    auto rdata = ConstantVector::GetData<uint8_t>(right);
    auto result_data = ConstantVector::GetData<bool>(result);

    bool is_null =
      OP::Operation(*ldata > 0, *rdata > 0, ConstantVector::IsNull(left),
                    ConstantVector::IsNull(right), *result_data);
    if (is_null) {
      ConstantVector::SetNull(result, count_t(count));
    }
    return;
  }
  // perform generic loop
  // we use uint8 to avoid load of gunk bools
  auto left_data = left.Values<uint8_t>();
  auto right_data = right.Values<uint8_t>();

  result.SetVectorType(VectorType::FLAT_VECTOR);
  auto result_data = FlatVector::Writer<bool>(result, count);
  if (left_data.CanHaveNull() || right_data.CanHaveNull()) {
    for (idx_t i = 0; i < count; i++) {
      auto left_entry = left_data[i];
      auto right_entry = right_data[i];
      bool result_value = false;
      bool is_null = OP::Operation(
        left_entry.GetValueUnsafe() > 0, right_entry.GetValueUnsafe() > 0,
        !left_entry.IsValid(), !right_entry.IsValid(), result_value);
      if (is_null) {
        result_data.WriteNull(result_value);
      } else {
        result_data.WriteValue(result_value);
      }
    }
  } else {
    for (idx_t i = 0; i < count; i++) {
      result_data.WriteValue(OP::SimpleOperation(left_data.GetValueUnsafe(i),
                                                 right_data.GetValueUnsafe(i)));
    }
  }
}

template<bool DECIDING>
struct TernaryOperation {
  static bool SimpleOperation(bool left, bool right) {
    return DECIDING ? left || right : left && right;
  }
  static bool Operation(bool left, bool right, bool left_null, bool right_null,
                        bool& result) {
    if (left_null && right_null) {
      // both NULL:
      // result is NULL
      return true;
    } else if (left_null) {
      // left is NULL:
      // result is right if right is the deciding value
      // result is NULL if it is not
      result = right;
      return right != DECIDING;
    } else if (right_null) {
      // right is NULL:
      // result is left if left is the deciding value
      // result is NULL if it is not
      result = left;
      return left != DECIDING;
    } else {
      // no NULL: perform the operation
      result = SimpleOperation(left, right);
      return false;
    }
  }
};

/*
SQL AND Rules:

TRUE  AND TRUE   = TRUE
TRUE  AND FALSE  = FALSE
TRUE  AND NULL   = NULL
FALSE AND TRUE   = FALSE
FALSE AND FALSE  = FALSE
FALSE AND NULL   = FALSE
NULL  AND TRUE   = NULL
NULL  AND FALSE  = FALSE
NULL  AND NULL   = NULL

Basically:
- Only true if both are true
- False if either is false (regardless of NULLs)
- NULL otherwise
*/
struct TernaryAnd : TernaryOperation<false> {
  static constexpr auto kName = "And";
};

/*
SQL OR Rules:

OR
TRUE  OR TRUE  = TRUE
TRUE  OR FALSE = TRUE
TRUE  OR NULL  = TRUE
FALSE OR TRUE  = TRUE
FALSE OR FALSE = FALSE
FALSE OR NULL  = NULL
NULL  OR TRUE  = TRUE
NULL  OR FALSE = NULL
NULL  OR NULL  = NULL

Basically:
- Only false if both are false
- True if either is true (regardless of NULLs)
- NULL otherwise
*/

struct TernaryOr : TernaryOperation<true> {
  static constexpr auto kName = "Or";
};

struct NotOperator {
  template<typename TA, typename TR>
  static TR Operation(TA left) {
    return !left;
  }
};

}  // namespace

void VectorOperations::And(const Vector& left, const Vector& right,
                           Vector& result) {
  TemplatedBooleanNullmask<TernaryAnd>(left, right, result);
}

void VectorOperations::Or(const Vector& left, const Vector& right,
                          Vector& result) {
  TemplatedBooleanNullmask<TernaryOr>(left, right, result);
}

void VectorOperations::Not(const Vector& input, Vector& result) {
  D_ASSERT(input.GetType() == LogicalType::BOOLEAN &&
           result.GetType() == LogicalType::BOOLEAN);
  UnaryExecutor::Execute<bool, bool, NotOperator>(input, result);
}

}  // namespace duckdb
