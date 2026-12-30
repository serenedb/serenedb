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

#include "iresearch/types/expression_type.hpp"
#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/operations/operations.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Select comparisons
//===--------------------------------------------------------------------===//
template<typename OP>
static bool TryPrimitiveSelectOperation(const Vector& left, const Vector& right,
                                        optional_ptr<const SelectionVector> sel,
                                        idx_t count,
                                        optional_ptr<SelectionVector> true_sel,
                                        optional_ptr<SelectionVector> false_sel,
                                        optional_ptr<ValidityMask> null_mask,
                                        idx_t& result) {
  if (null_mask) {
    auto left_validity = left.Validity();
    auto right_validity = right.Validity();
    if (left_validity.CanHaveNull() || right_validity.CanHaveNull()) {
      if (!sel) {
        sel = FlatVector::IncrementalSelectionVector();
      }
      for (idx_t i = 0; i < count; ++i) {
        if (!left_validity.IsValid(i) || !right_validity.IsValid(i)) {
          null_mask->SetInvalid(sel->get_index(i));
        }
      }
    }
  }
  return irs::ResolveOr<PrimitiveTypes::BoolAsByte>(
    left.GetType().InternalType(),
    [&]<typename T> IRS_FORCE_INLINE {
      result = BinaryExecutor::Select<T, T, OP>(
        left, right, sel.get(), count, true_sel.get(), false_sel.get());
      return true;
    },
    [] { return false; });
}

template<typename PREDICATE>
static idx_t ComparatorSelectOperation(const Vector& left, const Vector& right,
                                       optional_ptr<const SelectionVector> sel,
                                       idx_t count, const ExpressionType comp,
                                       optional_ptr<SelectionVector> true_sel,
                                       optional_ptr<SelectionVector> false_sel,
                                       optional_ptr<ValidityMask> null_mask,
                                       PREDICATE predicate) {
  Vector comparator_result(LogicalType::TINYINT, count);
  VectorOperations::ComparatorFill(left, right, comparator_result, count, comp);
  auto cmp_data = comparator_result.Values<int8_t>();

  if (!sel) {
    sel = FlatVector::IncrementalSelectionVector();
  }
  idx_t true_count = 0;
  idx_t false_count = 0;
  for (idx_t i = 0; i < count; i++) {
    auto result_idx = sel->get_index(i);
    auto entry = cmp_data[i];
    if (!entry.IsValid()) {
      // NULL result: goes to false_sel, mark in null_mask
      if (null_mask) {
        null_mask->SetInvalid(result_idx);
      }
      if (false_sel) {
        false_sel->set_index(false_count, result_idx);
      }
      false_count++;
    } else if (predicate(entry.GetValue())) {
      if (true_sel) {
        true_sel->set_index(true_count, result_idx);
      }
      true_count++;
    } else {
      if (false_sel) {
        false_sel->set_index(false_count, result_idx);
      }
      false_count++;
    }
  }
  return true_count;
}

idx_t VectorOperations::Equals(const Vector& left, const Vector& right,
                               optional_ptr<const SelectionVector> sel,
                               idx_t count,
                               optional_ptr<SelectionVector> true_sel,
                               optional_ptr<SelectionVector> false_sel,
                               optional_ptr<ValidityMask> null_mask) {
  idx_t result;
  if (TryPrimitiveSelectOperation<duckdb::Equals>(
        left, right, sel, count, true_sel, false_sel, null_mask, result)) {
    return result;
  }
  return ComparatorSelectOperation(
    left, right, sel, count, ExpressionType::COMPARE_EQUAL, true_sel, false_sel,
    null_mask, [](int8_t v) { return v == Comparator::VALUES_ARE_EQUAL; });
}

idx_t VectorOperations::NotEquals(const Vector& left, const Vector& right,
                                  optional_ptr<const SelectionVector> sel,
                                  idx_t count,
                                  optional_ptr<SelectionVector> true_sel,
                                  optional_ptr<SelectionVector> false_sel,
                                  optional_ptr<ValidityMask> null_mask) {
  idx_t result;
  if (TryPrimitiveSelectOperation<duckdb::NotEquals>(
        left, right, sel, count, true_sel, false_sel, null_mask, result)) {
    return result;
  }
  return ComparatorSelectOperation(
    left, right, sel, count, ExpressionType::COMPARE_NOTEQUAL, true_sel,
    false_sel, null_mask,
    [](int8_t v) { return v != Comparator::VALUES_ARE_EQUAL; });
}

idx_t VectorOperations::GreaterThan(const Vector& left, const Vector& right,
                                    optional_ptr<const SelectionVector> sel,
                                    idx_t count,
                                    optional_ptr<SelectionVector> true_sel,
                                    optional_ptr<SelectionVector> false_sel,
                                    optional_ptr<ValidityMask> null_mask) {
  idx_t result;
  if (TryPrimitiveSelectOperation<duckdb::GreaterThan>(
        left, right, sel, count, true_sel, false_sel, null_mask, result)) {
    return result;
  }
  return ComparatorSelectOperation(
    left, right, sel, count, ExpressionType::COMPARE_GREATERTHAN, true_sel,
    false_sel, null_mask, [](int8_t v) { return v > 0; });
}

idx_t VectorOperations::GreaterThanEquals(
  const Vector& left, const Vector& right,
  optional_ptr<const SelectionVector> sel, idx_t count,
  optional_ptr<SelectionVector> true_sel,
  optional_ptr<SelectionVector> false_sel,
  optional_ptr<ValidityMask> null_mask) {
  idx_t result;
  if (TryPrimitiveSelectOperation<duckdb::GreaterThanEquals>(
        left, right, sel, count, true_sel, false_sel, null_mask, result)) {
    return result;
  }
  return ComparatorSelectOperation(
    left, right, sel, count, ExpressionType::COMPARE_GREATERTHANOREQUALTO,
    true_sel, false_sel, null_mask, [](int8_t v) { return v >= 0; });
}

idx_t VectorOperations::LessThan(const Vector& left, const Vector& right,
                                 optional_ptr<const SelectionVector> sel,
                                 idx_t count,
                                 optional_ptr<SelectionVector> true_sel,
                                 optional_ptr<SelectionVector> false_sel,
                                 optional_ptr<ValidityMask> null_mask) {
  idx_t result;
  if (TryPrimitiveSelectOperation<duckdb::GreaterThan>(
        right, left, sel, count, true_sel, false_sel, null_mask, result)) {
    return result;
  }
  return ComparatorSelectOperation(
    left, right, sel, count, ExpressionType::COMPARE_LESSTHAN, true_sel,
    false_sel, null_mask, [](int8_t v) { return v < 0; });
}

idx_t VectorOperations::LessThanEquals(const Vector& left, const Vector& right,
                                       optional_ptr<const SelectionVector> sel,
                                       idx_t count,
                                       optional_ptr<SelectionVector> true_sel,
                                       optional_ptr<SelectionVector> false_sel,
                                       optional_ptr<ValidityMask> null_mask) {
  idx_t result;
  if (TryPrimitiveSelectOperation<duckdb::GreaterThanEquals>(
        right, left, sel, count, true_sel, false_sel, null_mask, result)) {
    return result;
  }
  return ComparatorSelectOperation(
    left, right, sel, count, ExpressionType::COMPARE_LESSTHANOREQUALTO,
    true_sel, false_sel, null_mask, [](int8_t v) { return v <= 0; });
}

}  // namespace duckdb
