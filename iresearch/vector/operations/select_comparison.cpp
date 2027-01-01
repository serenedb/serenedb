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
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/operations/operations.hpp"

namespace duckdb {
namespace {

//===--------------------------------------------------------------------===//
// Select comparisons
//===--------------------------------------------------------------------===//
template<typename... VALIDITY>
void MarkNulls(ValidityMask& null_mask, optional_ptr<const SelectionVector> sel,
               idx_t count, const VALIDITY&... validity) {
  if (!(validity.CanHaveNull() || ...)) {
    return;
  }
  if (!sel) {
    sel = FlatVector::IncrementalSelectionVector();
  }
  for (idx_t i = 0; i < count; ++i) {
    if (!(validity.IsValid(i) && ...)) {
      null_mask.SetInvalid(sel->get_index(i));
    }
  }
}

template<typename OP>
idx_t SelectOrders(const Vector& orders,
                   optional_ptr<const SelectionVector> sel, idx_t count,
                   optional_ptr<SelectionVector> true_sel,
                   optional_ptr<SelectionVector> false_sel) {
  const auto matches = [](int8_t order) IRS_FORCE_INLINE {
    return OP::Operation(order, Comparator::VALUES_ARE_EQUAL);
  };
  if (true_sel || false_sel) {
    return UnaryExecutor::Select<int8_t>(orders, sel.get(), count, matches,
                                         true_sel.get(), false_sel.get());
  }
  const auto values = orders.Values<int8_t>();
  idx_t true_count = 0;
  for (idx_t i = 0; i < count; i++) {
    const auto entry = values[i];
    true_count += entry.IsValid() && matches(entry.GetValue());
  }
  return true_count;
}

template<typename OP>
idx_t SelectComparison(const Vector& left, const Vector& right,
                       optional_ptr<const SelectionVector> sel, idx_t count,
                       optional_ptr<SelectionVector> true_sel,
                       optional_ptr<SelectionVector> false_sel,
                       optional_ptr<ValidityMask> null_mask) {
  const auto type = left.GetType().InternalType();
  if (null_mask && PrimitiveTypes::BoolAsByte::Contains(type)) {
    MarkNulls(*null_mask, sel, count, left.Validity(), right.Validity());
  }
  return irs::ResolveOr<PrimitiveTypes::BoolAsByte>(
    type,
    [&]<typename T> IRS_FORCE_INLINE {
      return BinaryExecutor::Select<T, T, OP>(left, right, sel.get(), count,
                                              true_sel.get(), false_sel.get());
    },
    [&] {
      Vector orders(LogicalType::TINYINT, count);
      VectorOperations::ComparatorFill(left, right, orders, count,
                                       ExpressionType::COMPARE_EQUAL);
      if (null_mask) {
        MarkNulls(*null_mask, sel, count, orders.Validity());
      }
      return SelectOrders<OP>(orders, sel, count, true_sel, false_sel);
    });
}

template<typename OP>
idx_t SelectDistinct(const Vector& left, const Vector& right,
                     optional_ptr<const SelectionVector> sel, idx_t count,
                     optional_ptr<SelectionVector> true_sel,
                     optional_ptr<SelectionVector> false_sel) {
  Vector orders(LogicalType::TINYINT, count);
  VectorOperations::DistinctComparatorFill(left, right, orders, count);
  return SelectOrders<OP>(orders, sel, count, true_sel, false_sel);
}

}  // namespace

idx_t VectorOperations::Equals(const Vector& left, const Vector& right,
                               optional_ptr<const SelectionVector> sel,
                               idx_t count,
                               optional_ptr<SelectionVector> true_sel,
                               optional_ptr<SelectionVector> false_sel,
                               optional_ptr<ValidityMask> null_mask) {
  return SelectComparison<duckdb::Equals>(left, right, sel, count, true_sel,
                                          false_sel, null_mask);
}

idx_t VectorOperations::NotEquals(const Vector& left, const Vector& right,
                                  optional_ptr<const SelectionVector> sel,
                                  idx_t count,
                                  optional_ptr<SelectionVector> true_sel,
                                  optional_ptr<SelectionVector> false_sel,
                                  optional_ptr<ValidityMask> null_mask) {
  return SelectComparison<duckdb::NotEquals>(left, right, sel, count, true_sel,
                                             false_sel, null_mask);
}

idx_t VectorOperations::GreaterThan(const Vector& left, const Vector& right,
                                    optional_ptr<const SelectionVector> sel,
                                    idx_t count,
                                    optional_ptr<SelectionVector> true_sel,
                                    optional_ptr<SelectionVector> false_sel,
                                    optional_ptr<ValidityMask> null_mask) {
  return SelectComparison<duckdb::GreaterThan>(left, right, sel, count,
                                               true_sel, false_sel, null_mask);
}

idx_t VectorOperations::GreaterThanEquals(
  const Vector& left, const Vector& right,
  optional_ptr<const SelectionVector> sel, idx_t count,
  optional_ptr<SelectionVector> true_sel,
  optional_ptr<SelectionVector> false_sel,
  optional_ptr<ValidityMask> null_mask) {
  return SelectComparison<duckdb::GreaterThanEquals>(
    left, right, sel, count, true_sel, false_sel, null_mask);
}

idx_t VectorOperations::LessThan(const Vector& left, const Vector& right,
                                 optional_ptr<const SelectionVector> sel,
                                 idx_t count,
                                 optional_ptr<SelectionVector> true_sel,
                                 optional_ptr<SelectionVector> false_sel,
                                 optional_ptr<ValidityMask> null_mask) {
  return GreaterThan(right, left, sel, count, true_sel, false_sel, null_mask);
}

idx_t VectorOperations::LessThanEquals(const Vector& left, const Vector& right,
                                       optional_ptr<const SelectionVector> sel,
                                       idx_t count,
                                       optional_ptr<SelectionVector> true_sel,
                                       optional_ptr<SelectionVector> false_sel,
                                       optional_ptr<ValidityMask> null_mask) {
  return GreaterThanEquals(right, left, sel, count, true_sel, false_sel,
                           null_mask);
}

// true := A != B with nulls being equal
idx_t VectorOperations::DistinctFrom(const Vector& left, const Vector& right,
                                     optional_ptr<const SelectionVector> sel,
                                     idx_t count,
                                     optional_ptr<SelectionVector> true_sel,
                                     optional_ptr<SelectionVector> false_sel) {
  return SelectDistinct<duckdb::NotEquals>(left, right, sel, count, true_sel,
                                           false_sel);
}

// true := A == B with nulls being equal
idx_t VectorOperations::NotDistinctFrom(
  const Vector& left, const Vector& right,
  optional_ptr<const SelectionVector> sel, idx_t count,
  optional_ptr<SelectionVector> true_sel,
  optional_ptr<SelectionVector> false_sel) {
  return SelectDistinct<duckdb::Equals>(left, right, sel, count, true_sel,
                                        false_sel);
}

// true := A > B with nulls being maximal
idx_t VectorOperations::DistinctGreaterThan(
  const Vector& left, const Vector& right,
  optional_ptr<const SelectionVector> sel, idx_t count,
  optional_ptr<SelectionVector> true_sel,
  optional_ptr<SelectionVector> false_sel,
  optional_ptr<ValidityMask> null_mask) {
  return SelectDistinct<duckdb::GreaterThan>(left, right, sel, count, true_sel,
                                             false_sel);
}

// true := A >= B with nulls being maximal
idx_t VectorOperations::DistinctGreaterThanEquals(
  const Vector& left, const Vector& right,
  optional_ptr<const SelectionVector> sel, idx_t count,
  optional_ptr<SelectionVector> true_sel,
  optional_ptr<SelectionVector> false_sel,
  optional_ptr<ValidityMask> null_mask) {
  return SelectDistinct<duckdb::GreaterThanEquals>(left, right, sel, count,
                                                   true_sel, false_sel);
}

// true := A < B with nulls being maximal
idx_t VectorOperations::DistinctLessThan(
  const Vector& left, const Vector& right,
  optional_ptr<const SelectionVector> sel, idx_t count,
  optional_ptr<SelectionVector> true_sel,
  optional_ptr<SelectionVector> false_sel,
  optional_ptr<ValidityMask> null_mask) {
  return SelectDistinct<duckdb::LessThan>(left, right, sel, count, true_sel,
                                          false_sel);
}

// true := A <= B with nulls being maximal
idx_t VectorOperations::DistinctLessThanEquals(
  const Vector& left, const Vector& right,
  optional_ptr<const SelectionVector> sel, idx_t count,
  optional_ptr<SelectionVector> true_sel,
  optional_ptr<SelectionVector> false_sel,
  optional_ptr<ValidityMask> null_mask) {
  return SelectDistinct<duckdb::LessThanEquals>(left, right, sel, count,
                                                true_sel, false_sel);
}

}  // namespace duckdb
