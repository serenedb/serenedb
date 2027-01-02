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

#include "server/execution/join/mark_join_row_comparison.hpp"

#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/struct.hpp"

namespace duckdb {

static void CompareRowEqualityInternal(RowPart part, const Vector& left,
                                       idx_t left_row, idx_t left_count,
                                       const Vector& right, idx_t right_count,
                                       const bool active[], bool row_is_false[],
                                       bool row_is_unknown[]) {
  StackDepth::Check();
  const auto eligible = [active, row_is_false](idx_t i) {
    return !row_is_false[i] && (!active || active[i]);
  };
  const auto set_false = [row_is_false, row_is_unknown](idx_t i) {
    row_is_false[i] = true;
    row_is_unknown[i] = false;
  };
  const auto compare_nulls = [part, row_is_unknown, set_false](
                               idx_t i, bool left_valid, bool right_valid) {
    if (part != RowPart::Field) {
      row_is_unknown[i] = true;
    } else if (left_valid != right_valid) {
      set_false(i);
    }
  };
  if (left.GetType().id() != LogicalTypeId::TUPLE) {
    const auto compare = [&](bool valid, const auto& entries,
                             const auto& matches) {
      for (idx_t i = 0; i < right_count; ++i) {
        if (!eligible(i)) {
          continue;
        }
        const auto entry = entries[i];
        if (!valid || !entry.IsValid()) {
          compare_nulls(i, valid, entry.IsValid());
        } else if (!matches(entry.GetValue())) {
          set_false(i);
        }
      }
    };
    if (!left.GetType().IsNested() && !left.GetType().IsFloating()) {
      return irs::Resolve<PrimitiveTypes::BoolAsByte>(
        left.GetType().InternalType(), [&]<typename T> IRS_FORCE_INLINE {
          const auto values = left.Values<T>();
          const auto entry = values[left_row];
          compare(entry.IsValid(), right.Values<T>(), [&](const T& value) {
            return Equals::Operation<T>(entry.GetValue(), value);
          });
        });
    }
    Vector left_reference(left.GetType(), 1);
    ConstantVector::Reference(left_reference, count_t(right_count), left,
                              left_row, left_count);
    Vector comparison(LogicalType::BOOLEAN, right_count);
    if (part == RowPart::Field) {
      VectorOperations::NotDistinctFrom(left_reference, right, comparison);
    } else {
      VectorOperations::Equals(left_reference, right, comparison);
    }
    return compare(true, comparison.Values<bool>(),
                   [](bool match) { return match; });
  }

  D_ASSERT(right.GetType().id() == LogicalTypeId::TUPLE);
  UnifiedVectorFormat left_format;
  UnifiedVectorFormat right_format;
  left.ToUnifiedFormat(left_format);
  right.ToUnifiedFormat(right_format);
  auto left_idx = left_format.sel->get_index(left_row);

  bool child_active[STANDARD_VECTOR_SIZE];
  const bool valid = left_format.validity.RowIsValid(left_idx);
  if (!valid || right_format.validity.CanHaveNull()) {
    for (idx_t i = 0; i < right_count; ++i) {
      child_active[i] = false;
      if (!eligible(i)) {
        continue;
      }
      const bool right_valid =
        right_format.validity.RowIsValid(right_format.sel->get_index(i));
      if (valid && right_valid) {
        child_active[i] = true;
      } else {
        compare_nulls(i, valid, right_valid);
      }
    }
    active = child_active;
  }

  auto& left_children = StructVector::GetEntries(left);
  auto& right_children = StructVector::GetEntries(right);
  D_ASSERT(left_children.size() == right_children.size());
  for (idx_t child_idx = 0; child_idx < left_children.size(); child_idx++) {
    CompareRowEqualityInternal(
      part == RowPart::Whole ? RowPart::Column : RowPart::Field,
      left_children[child_idx], left_row, left_count, right_children[child_idx],
      right_count, active, row_is_false, row_is_unknown);
  }
}

void MarkJoinRowComparison::CompareEquality(RowPart part, const Vector& left,
                                            idx_t left_row, idx_t left_count,
                                            const Vector& right,
                                            idx_t right_count,
                                            bool row_is_false[],
                                            bool row_is_unknown[]) {
  D_ASSERT(left.GetType() == right.GetType());
  D_ASSERT(right_count <= STANDARD_VECTOR_SIZE);
  CompareRowEqualityInternal(part, left, left_row, left_count, right,
                             right_count, nullptr, row_is_false,
                             row_is_unknown);
  for (idx_t right_row = 0; right_row < right_count; right_row++) {
    D_ASSERT(!row_is_false[right_row] || !row_is_unknown[right_row]);
  }
}

}  // namespace duckdb
