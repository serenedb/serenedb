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
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"

namespace duckdb {
namespace {

struct Answers {
  Answers(const Vector& booleans, idx_t count)
    : is_true(RowMask::OfTrue(booleans, count)),
      is_false(RowMask::OfValid(booleans, count)) {
    is_false -= is_true;
  }

  RowMask is_true;
  RowMask is_false;
};

template<typename COMBINE>
void CombineAnswers(const Vector& left, const Vector& right, Vector& result,
                    COMBINE&& combine) {
  D_ASSERT(left.GetType().id() == LogicalTypeId::BOOLEAN &&
           right.GetType().id() == LogicalTypeId::BOOLEAN &&
           result.GetType().id() == LogicalTypeId::BOOLEAN);
  const bool left_is_constant =
    left.GetVectorType() == VectorType::CONSTANT_VECTOR;
  const bool right_is_constant =
    right.GetVectorType() == VectorType::CONSTANT_VECTOR;
  if (!left_is_constant && !right_is_constant && left.size() != right.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Mismatch in input vector sizes for AND or OR - left has ",
              left.size(), " rows but right has ", right.size()));
  }
  const bool is_constant = left_is_constant && right_is_constant;
  const auto count = left_is_constant ? right.size() : left.size();
  const auto answer_count = is_constant ? 1 : count;
  Answers answers(left, answer_count);
  combine(answers, Answers(right, answer_count));
  VectorOperations::SetBooleans(result, answers.is_true);
  auto unknown = ~answers.is_true;
  unknown -= answers.is_false;
  VectorOperations::SetNull(result, unknown);
  if (is_constant) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
    FlatVector::SetSize(result, count);
  }
}

struct NotOperator {
  template<typename TA, typename TR>
  static TR Operation(TA left) {
    return !left;
  }
};

}  // namespace

void VectorOperations::And(const Vector& left, const Vector& right,
                           Vector& result) {
  CombineAnswers(left, right, result,
                 [](Answers& answers, const Answers& others) {
                   answers.is_true &= others.is_true;
                   answers.is_false |= others.is_false;
                 });
}

void VectorOperations::Or(const Vector& left, const Vector& right,
                          Vector& result) {
  CombineAnswers(left, right, result,
                 [](Answers& answers, const Answers& others) {
                   answers.is_true |= others.is_true;
                   answers.is_false &= others.is_false;
                 });
}

void VectorOperations::Not(const Vector& input, Vector& result) {
  D_ASSERT(input.GetType() == LogicalType::BOOLEAN &&
           result.GetType() == LogicalType::BOOLEAN);
  UnaryExecutor::Execute<bool, bool, NotOperator>(input, result);
}

}  // namespace duckdb
