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

// This file contains the implementation of the comparison
// operations == != >= <= > <

#include "iresearch/types/operator/comparison.hpp"

#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/struct.hpp"

namespace duckdb {

template<typename T>
static bool EqualsFloat(T left, T right) {
  if (Value::IsNan(left) && Value::IsNan(right)) [[unlikely]] {
    return true;
  }
  return left == right;
}

template<>
bool Equals::Operation(const float& left, const float& right) {
  return EqualsFloat<float>(left, right);
}

template<>
bool Equals::Operation(const double& left, const double& right) {
  return EqualsFloat<double>(left, right);
}

template<typename T>
static bool GreaterThanFloat(T left, T right) {
  // handle nans
  // nan is always bigger than everything else
  bool left_is_nan = Value::IsNan(left);
  bool right_is_nan = Value::IsNan(right);
  // if right is nan, there is no number that is bigger than right
  if (right_is_nan) [[unlikely]] {
    return false;
  }
  // if left is nan, but right is not, left is always bigger
  if (left_is_nan) [[unlikely]] {
    return true;
  }
  return left > right;
}

template<>
bool GreaterThan::Operation(const float& left, const float& right) {
  return GreaterThanFloat<float>(left, right);
}

template<>
bool GreaterThan::Operation(const double& left, const double& right) {
  return GreaterThanFloat<double>(left, right);
}

template<typename T>
static bool GreaterThanEqualsFloat(T left, T right) {
  // handle nans
  // nan is always bigger than everything else
  bool left_is_nan = Value::IsNan(left);
  bool right_is_nan = Value::IsNan(right);
  // if right is nan, there is no bigger number
  // we only return true if left is also nan (in which case the numbers are
  // equal)
  if (right_is_nan) [[unlikely]] {
    return left_is_nan;
  }
  // if left is nan, but right is not, left is always bigger
  if (left_is_nan) [[unlikely]] {
    return true;
  }
  return left >= right;
}

template<>
bool GreaterThanEquals::Operation(const float& left, const float& right) {
  return GreaterThanEqualsFloat<float>(left, right);
}

template<>
bool GreaterThanEquals::Operation(const double& left, const double& right) {
  return GreaterThanEqualsFloat<double>(left, right);
}

template<typename T>
static int8_t ComparatorFloat(T left, T right) {
  bool left_is_nan = Value::IsNan(left);
  bool right_is_nan = Value::IsNan(right);
  if (left_is_nan || right_is_nan) [[unlikely]] {
    if (left_is_nan && right_is_nan) {
      return Comparator::VALUES_ARE_EQUAL;
    }
    // NaN is bigger than anything
    return left_is_nan ? Comparator::LEFT_IS_GREATER
                       : Comparator::RIGHT_IS_GREATER;
  }
  if (left < right) {
    return Comparator::RIGHT_IS_GREATER;
  }
  if (left > right) {
    return Comparator::LEFT_IS_GREATER;
  }
  return Comparator::VALUES_ARE_EQUAL;
}

template<>
int8_t Comparator::Operation(const float& left, const float& right) {
  return ComparatorFloat<float>(left, right);
}

template<>
int8_t Comparator::Operation(const double& left, const double& right) {
  return ComparatorFloat<double>(left, right);
}

template<typename OP>
static void ExecuteComparison(const Vector& left, const Vector& right,
                              Vector& result) {
  D_ASSERT(left.GetType().InternalType() == right.GetType().InternalType());
  irs::ResolveOr<PrimitiveTypes::BoolAsByte>(
    left.GetType().InternalType(),
    // Fast path: direct BinaryExecutor for primitive types (single pass, no
    // intermediate vector)
    [&]<typename T> IRS_FORCE_INLINE {
      BinaryExecutor::Execute<T, T, bool, OP>(left, right, result);
    },
    [&] {
      D_ASSERT(result.GetType() == LogicalType::BOOLEAN);
      Vector orders(LogicalType::TINYINT);
      VectorOperations::Comparator(left, right, orders,
                                   ExpressionType::COMPARE_EQUAL);
      if (left.GetVectorType() == VectorType::CONSTANT_VECTOR &&
          right.GetVectorType() == VectorType::CONSTANT_VECTOR) {
        // the comparison of two constants is a constant
        orders.SetVectorType(VectorType::CONSTANT_VECTOR);
      }
      UnaryExecutor::Execute<int8_t, bool>(
        orders, result, [](int8_t order) IRS_FORCE_INLINE {
          return OP::Operation(order, Comparator::VALUES_ARE_EQUAL);
        });
    });
}

template<typename OP>
static void ExecuteDistinct(const Vector& left, const Vector& right,
                            Vector& result) {
  D_ASSERT(result.GetType() == LogicalType::BOOLEAN);
  Vector orders(LogicalType::TINYINT);
  VectorOperations::DistinctComparator(left, right, orders);
  const auto count = orders.size();
  const auto values = orders.Values<int8_t>();
  result.SetVectorType(VectorType::FLAT_VECTOR);
  auto writer = FlatVector::Writer<bool>(result, count);
  for (idx_t i = 0; i < count; i++) {
    writer.WriteValue(
      OP::Operation(values.GetValueUnsafe(i), Comparator::VALUES_ARE_EQUAL));
  }
}

static idx_t GetComparisonCount(const Vector& left, const Vector& right,
                                const char* fname) {
  const bool left_is_const =
    left.GetVectorType() == VectorType::CONSTANT_VECTOR;
  const bool right_is_const =
    right.GetVectorType() == VectorType::CONSTANT_VECTOR;
  if (!left_is_const && !right_is_const && left.size() != right.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Mismatch in input vector sizes for ", fname, " - left has ",
              left.size(), " rows but right has ", right.size()));
  }
  return left_is_const ? right.size() : left.size();
}

void VectorOperations::Equals(const Vector& left, const Vector& right,
                              Vector& result) {
  ExecuteComparison<duckdb::Equals>(left, right, result);
}

void VectorOperations::NotEquals(const Vector& left, const Vector& right,
                                 Vector& result) {
  ExecuteComparison<duckdb::NotEquals>(left, right, result);
}

void VectorOperations::GreaterThan(const Vector& left, const Vector& right,
                                   Vector& result) {
  ExecuteComparison<duckdb::GreaterThan>(left, right, result);
}

void VectorOperations::GreaterThanEquals(const Vector& left,
                                         const Vector& right, Vector& result) {
  ExecuteComparison<duckdb::GreaterThanEquals>(left, right, result);
}

void VectorOperations::LessThan(const Vector& left, const Vector& right,
                                Vector& result) {
  // NOLINTNEXTLINE: flip right / left (left < right is equal to right > left)
  GreaterThan(right, left, result);
}

void VectorOperations::LessThanEquals(const Vector& left, const Vector& right,
                                      Vector& result) {
  // NOLINTNEXTLINE: flip right / left (left <= right is equal to right >= left)
  GreaterThanEquals(right, left, result);
}

void VectorOperations::DistinctFrom(const Vector& left, const Vector& right,
                                    Vector& result) {
  ExecuteDistinct<duckdb::NotEquals>(left, right, result);
}

void VectorOperations::NotDistinctFrom(const Vector& left, const Vector& right,
                                       Vector& result) {
  ExecuteDistinct<duckdb::Equals>(left, right, result);
}

template<typename T, bool DISTINCT>
static void OrderValues(const Vector& left, const Vector& right,
                        int8_t* result_data, const SelectionVector& lhs_sel,
                        const SelectionVector& rhs_sel, idx_t sel_count,
                        optional_ptr<ValidityMask> result_validity) {
  UnifiedVectorFormat left_format, right_format;
  left.ToUnifiedFormat(left_format);
  right.ToUnifiedFormat(right_format);
  auto ldata = UnifiedVectorFormat::GetData<T>(left_format);
  auto rdata = UnifiedVectorFormat::GetData<T>(right_format);
  for (idx_t i = 0; i < sel_count; i++) {
    auto lidx = left_format.sel->get_index(lhs_sel.get_index(i));
    auto ridx = right_format.sel->get_index(rhs_sel.get_index(i));
    bool left_null = !left_format.validity.RowIsValid(lidx);
    bool right_null = !right_format.validity.RowIsValid(ridx);
    if constexpr (DISTINCT) {
      result_data[i] = duckdb::DistinctComparator::Operation<T>(
        ldata[lidx], rdata[ridx], left_null, right_null);
    } else if (left_null || right_null) {
      result_validity->SetInvalid(i);
    } else {
      result_data[i] =
        duckdb::Comparator::Operation<T>(ldata[lidx], rdata[ridx]);
    }
  }
}

static int8_t DistinctNullComparator(bool left_null, bool right_null) {
  if (left_null && right_null) {
    return Comparator::VALUES_ARE_EQUAL;
  }
  // default is NULLS LAST - i.e. NULL is greater than every non-NULL value
  if (left_null) {
    return Comparator::LEFT_IS_GREATER;
  }
  return Comparator::RIGHT_IS_GREATER;
}

// remaining tracks which rows still need child comparison
// along with their corresponding lhs/rhs selection indices
struct RemainingRows {
  explicit RemainingRows(idx_t capacity)
    : lhs_sel(capacity), rhs_sel(capacity), result_sel(capacity) {}

  IRS_FORCE_INLINE void Set(idx_t at, idx_t lhs_idx, idx_t rhs_idx,
                            idx_t result_idx) {
    lhs_sel.set_index(at, lhs_idx);
    rhs_sel.set_index(at, rhs_idx);
    result_sel.set_index(at, result_idx);
  }

  // DONE(i, kept) returns true if row i is done, else kept is its new position.
  template<typename DONE>
  void EraseIf(DONE done) {
    const auto previous_count = count;
    idx_t kept = 0;
    for (idx_t i = 0; i < previous_count; i++) {
      if (!done(i, kept)) {
        Set(kept, lhs_sel.get_index(i), rhs_sel.get_index(i),
            result_sel.get_index(i));
        kept++;
      }
    }
    count = kept;
  }

  IRS_FORCE_INLINE bool Resolve(idx_t i, int8_t order,
                                int8_t* result_data) const {
    if (order == Comparator::VALUES_ARE_EQUAL) {
      // still equal at this position - need to check the next entry
      return false;
    }
    // not equal at this position - we found the final result for this row
    result_data[result_sel.get_index(i)] = order;
    return true;
  }

  void Scatter(const int8_t* child_result, int8_t* result_data) {
    EraseIf([&](idx_t i, idx_t) IRS_FORCE_INLINE {
      return Resolve(i, child_result[i], result_data);
    });
  }

  SelectionVector lhs_sel;
  SelectionVector rhs_sel;
  SelectionVector result_sel;
  idx_t count = 0;
};

// forward declaration - nested comparators call OrderRows recursively for
// children
static void OrderRows(const Vector& left, const Vector& right,
                      int8_t* result_data, const SelectionVector& lhs_sel,
                      const SelectionVector& rhs_sel, idx_t sel_count,
                      optional_ptr<ValidityMask> result_validity = nullptr);

static RemainingRows NestedValidity(
  const Vector& left, const Vector& right, int8_t* result_data,
  const SelectionVector& lhs_sel, const SelectionVector& rhs_sel,
  idx_t sel_count, optional_ptr<ValidityMask> result_validity) {
  RemainingRows remaining(sel_count);
  const auto left_validity = left.Validity();
  const auto right_validity = right.Validity();

  bool has_nulls = left_validity.CanHaveNull() || right_validity.CanHaveNull();
  if (!has_nulls) {
    memset(result_data, 0, sel_count * sizeof(int8_t));
    for (idx_t i = 0; i < sel_count; i++) {
      remaining.Set(i, lhs_sel.get_index(i), rhs_sel.get_index(i), i);
    }
    remaining.count = sel_count;
  } else {
    idx_t remaining_count = 0;
    for (idx_t i = 0; i < sel_count; i++) {
      const auto lhs_idx = lhs_sel.get_index(i);
      const auto rhs_idx = rhs_sel.get_index(i);
      bool left_null = !left_validity.IsValid(lhs_idx);
      bool right_null = !right_validity.IsValid(rhs_idx);
      if (left_null || right_null) {
        if (!result_validity) {
          // DISTINCT
          result_data[i] = DistinctNullComparator(left_null, right_null);
        } else {
          // regular comparison - set NULL if any value is NULL
          result_validity->SetInvalid(i);
        }
      } else {
        result_data[i] = Comparator::VALUES_ARE_EQUAL;
        remaining.Set(remaining_count, lhs_idx, rhs_idx, i);
        remaining_count++;
      }
    }
    remaining.count = remaining_count;
  }

  return remaining;
}

static void StructComparator(const Vector& left, const Vector& right,
                             int8_t* result_data, RemainingRows& remaining) {
  auto& lchildren = StructVector::GetEntries(left);
  auto& rchildren = StructVector::GetEntries(right);
  D_ASSERT(lchildren.size() == rchildren.size());

  // compare child vectors one by one
  // child results are written densely, then scattered back to the correct
  // output positions
  auto child_result = std::make_unique_for_overwrite<int8_t[]>(remaining.count);
  for (idx_t child_idx = 0; child_idx < lchildren.size() && remaining.count > 0;
       child_idx++) {
    // children always compare with distinct semantics - a NULL child makes
    // the structs distinct rather than the result NULL, matching the Value
    // comparison path. only a NULL struct itself makes the result NULL,
    // which the validity pass handled
    OrderRows(lchildren[child_idx], rchildren[child_idx], child_result.get(),
              remaining.lhs_sel, remaining.rhs_sel, remaining.count);
    remaining.Scatter(child_result.get(), result_data);
  }
}

static void UnionComparator(const Vector& left, const Vector& right,
                            int8_t* result_data, RemainingRows& remaining,
                            ValidityMask& result_validity) {
  // UNION data columns are independent, so we can just treat them as disjoint
  // single columns
  D_ASSERT(left.GetType().id() == LogicalTypeId::UNION);
  auto& lchildren = StructVector::GetEntries(left);
  auto& rchildren = StructVector::GetEntries(right);
  D_ASSERT(lchildren.size() == rchildren.size());

  // compare child vectors one by one
  // child results are written densely, then scattered back to the correct
  // output positions
  auto child_result = std::make_unique_for_overwrite<int8_t[]>(remaining.count);
  ValidityMask child_validity(remaining.count);
  const auto compare_child = [&](idx_t child_idx, auto is_current) {
    child_validity.SetAllValid(remaining.count);
    OrderRows(lchildren[child_idx], rchildren[child_idx], child_result.get(),
              remaining.lhs_sel, remaining.rhs_sel, remaining.count,
              child_validity);
    remaining.EraseIf([&](idx_t i, idx_t) IRS_FORCE_INLINE {
      // Keep if not the current column
      if (!is_current(i)) {
        return false;
      }
      if (!child_validity.RowIsValidUnsafe(i)) {
        result_validity.SetInvalid(remaining.result_sel.get_index(i));
        return true;
      }
      return remaining.Resolve(i, child_result[i], result_data);
    });
  };
  compare_child(0, [](idx_t) IRS_FORCE_INLINE { return true; });

  // For SQL-equality comparisons of UNION types,
  // we don't know if the NULL means NULL or a different column
  // So we have to further restrict the comparison by column index
  UnifiedVectorFormat key_format;
  lchildren[0].ToUnifiedFormat(key_format);
  const uint8_t* key_data = UnifiedVectorFormat::GetData<uint8_t>(key_format);
  for (idx_t child_idx = 1; child_idx < lchildren.size() && remaining.count > 0;
       child_idx++) {
    compare_child(child_idx, [&](idx_t i) IRS_FORCE_INLINE {
      const idx_t key_idx =
        key_format.sel->get_index(remaining.lhs_sel.get_index(i));
      return key_data[key_idx] == child_idx - 1;
    });
  }
}

struct ListEntryAccessor {
  static const Vector& GetChild(const Vector& vector) {
    return ListVector::GetChild(vector);
  }
  static idx_t GetOffset(UnifiedVectorFormat& format, idx_t sel_idx) {
    auto entries = UnifiedVectorFormat::GetData<list_entry_t>(format);
    auto idx = format.sel->get_index(sel_idx);
    return entries[idx].offset;
  }
  static idx_t GetLength(UnifiedVectorFormat& format, idx_t sel_idx) {
    auto entries = UnifiedVectorFormat::GetData<list_entry_t>(format);
    auto idx = format.sel->get_index(sel_idx);
    return entries[idx].length;
  }
};

struct ArrayEntryAccessor {
  explicit ArrayEntryAccessor(idx_t array_size) : array_size(array_size) {}
  static const Vector& GetChild(const Vector& vector) {
    return ArrayVector::GetChild(vector);
  }
  idx_t GetOffset(UnifiedVectorFormat& format, idx_t sel_idx) {
    return format.sel->get_index(sel_idx) * array_size;
  }
  idx_t GetLength(UnifiedVectorFormat&, idx_t) { return array_size; }
  idx_t array_size;
};

template<typename ACCESSOR>
static void ListOrArrayComparator(const Vector& left, const Vector& right,
                                  int8_t* result_data, RemainingRows& remaining,
                                  ACCESSOR accessor) {
  UnifiedVectorFormat left_format, right_format;
  left.ToUnifiedFormat(left_format);
  right.ToUnifiedFormat(right_format);
  auto& left_child = accessor.GetChild(left);
  auto& right_child = accessor.GetChild(right);

  // iterate position-by-position through child elements of the list / array
  SelectionVector left_child_sel(remaining.count);
  SelectionVector right_child_sel(remaining.count);
  auto child_result = std::make_unique_for_overwrite<int8_t[]>(remaining.count);

  for (idx_t index_in_list = 0; remaining.count > 0; index_in_list++) {
    // resolve the rows whose list ran out of elements, and compact the
    // selections to the rest
    remaining.EraseIf([&](idx_t i, idx_t kept) IRS_FORCE_INLINE {
      const auto lhs_idx = remaining.lhs_sel.get_index(i);
      const auto rhs_idx = remaining.rhs_sel.get_index(i);
      bool left_exhausted =
        index_in_list >= accessor.GetLength(left_format, lhs_idx);
      bool right_exhausted =
        index_in_list >= accessor.GetLength(right_format, rhs_idx);
      if (!left_exhausted && !right_exhausted) {
        auto left_offset = accessor.GetOffset(left_format, lhs_idx);
        auto right_offset = accessor.GetOffset(right_format, rhs_idx);
        left_child_sel.set_index(kept, left_offset + index_in_list);
        right_child_sel.set_index(kept, right_offset + index_in_list);
        return false;
      }
      // either (or both) lists are exhausted at this position
      if (!left_exhausted || !right_exhausted) {
        // one of the lists is shorter than the other - the shorter list is the
        // smallest
        result_data[remaining.result_sel.get_index(i)] =
          left_exhausted ? Comparator::RIGHT_IS_GREATER
                         : Comparator::LEFT_IS_GREATER;
      }
      // else: same length, all elements matched - result stays 0
      return true;
    });
    if (remaining.count == 0) {
      break;
    }

    // compare child elements at this position
    // child elements always compare with distinct semantics - a NULL
    // element makes the lists distinct rather than the result NULL, which
    // is what the Value comparison path does too. only a NULL list itself
    // makes the result NULL, which the validity pass handled
    OrderRows(left_child, right_child, child_result.get(), left_child_sel,
              right_child_sel, remaining.count);
    // partition into resolved vs still-remaining
    remaining.Scatter(child_result.get(), result_data);
  }
}

static void OrderRows(const Vector& left, const Vector& right,
                      int8_t* result_data, const SelectionVector& lhs_sel,
                      const SelectionVector& rhs_sel, idx_t sel_count,
                      optional_ptr<ValidityMask> result_validity) {
  D_ASSERT(left.GetType().InternalType() == right.GetType().InternalType());
  irs::ResolveOr<PrimitiveTypes::BoolAsByte>(
    left.GetType().InternalType(),
    [&]<typename T> IRS_FORCE_INLINE {
      irs::Resolve(!result_validity, [&]<bool DISTINCT> IRS_FORCE_INLINE {
        OrderValues<T, DISTINCT>(left, right, result_data, lhs_sel, rhs_sel,
                                 sel_count, result_validity);
      });
    },
    [&] {
      if (sel_count == 0) {
        return;
      }
      auto remaining = NestedValidity(left, right, result_data, lhs_sel,
                                      rhs_sel, sel_count, result_validity);
      if (remaining.count == 0) {
        return;
      }
      switch (left.GetType().InternalType()) {
        case PhysicalType::STRUCT:
          if (result_validity && left.GetType().id() == LogicalTypeId::UNION) {
            UnionComparator(left, right, result_data, remaining,
                            *result_validity);
          } else {
            StructComparator(left, right, result_data, remaining);
          }
          break;
        case PhysicalType::LIST:
          ListOrArrayComparator(left, right, result_data, remaining,
                                ListEntryAccessor());
          break;
        case PhysicalType::ARRAY:
          ListOrArrayComparator(
            left, right, result_data, remaining,
            ArrayEntryAccessor(ArrayType::GetSize(left.GetType())));
          break;
        default:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("Invalid type for comparator"));
      }
    });
}

void VectorOperations::ComparatorFill(const Vector& left, const Vector& right,
                                      Vector& result, idx_t count,
                                      const ExpressionType comp) {
  D_ASSERT(result.GetType() == LogicalType::TINYINT);
  result.SetVectorType(VectorType::FLAT_VECTOR);
  auto result_data = FlatVector::GetDataMutable<int8_t>(result);
  auto& sel = *FlatVector::IncrementalSelectionVector();
  auto& validity = FlatVector::ValidityMutable(result);
  OrderRows(left, right, result_data, sel, sel, count, validity);
  FlatVector::SetSize(result, count);
}

void VectorOperations::Comparator(const Vector& left, const Vector& right,
                                  Vector& result, const ExpressionType comp) {
  const auto count = GetComparisonCount(left, right, "Comparator");
  ComparatorFill(left, right, result, count, comp);
}

template<typename T, typename OP>
static void DistinctExecuteGenericLoop(const T* IRS_RESTRICT ldata,
                                       const T* IRS_RESTRICT rdata,
                                       int8_t* IRS_RESTRICT result_data,
                                       const SelectionVector* IRS_RESTRICT lsel,
                                       const SelectionVector* IRS_RESTRICT rsel,
                                       idx_t count, const ValidityMask& lmask,
                                       const ValidityMask& rmask) {
  for (idx_t i = 0; i < count; i++) {
    auto lindex = lsel->get_index(i);
    auto rindex = rsel->get_index(i);
    result_data[i] = OP::template Operation<T>(ldata[lindex], rdata[rindex],
                                               !lmask.RowIsValid(lindex),
                                               !rmask.RowIsValid(rindex));
  }
}

template<typename T, typename OP, bool LEFT_FLAT, bool LEFT_NULLS>
static void DistinctExecuteConstantRightLoop(const T* IRS_RESTRICT ldata,
                                             const T& rvalue,
                                             int8_t* IRS_RESTRICT result_data,
                                             const SelectionVector& lsel,
                                             idx_t count,
                                             const ValidityMask& lmask) {
  for (idx_t i = 0; i < count; i++) {
    const auto lindex = LEFT_FLAT ? i : lsel.get_index(i);
    result_data[i] = OP::template Operation<T>(
      ldata[lindex], rvalue, LEFT_NULLS && !lmask.RowIsValid(lindex), false);
  }
}

template<typename T>
static constexpr bool COMPARES_FLAT =
  std::is_integral_v<T> && sizeof(T) >= sizeof(int32_t);

template<typename T, typename RIGHT>
static void CompareFlat(const T* IRS_RESTRICT ldata, const RIGHT right,
                        int8_t* IRS_RESTRICT result_data, const idx_t count) {
  for (idx_t i = 0; i < count; i++) {
    const T rvalue = right(i);
    result_data[i] =
      static_cast<int8_t>((ldata[i] >= rvalue) + (ldata[i] > rvalue) - 1);
  }
}

template<typename T, typename OP, bool LEFT_FLAT>
static void DistinctExecuteConstantRight(const UnifiedVectorFormat& ldata,
                                         const T& rvalue, int8_t* result_data,
                                         idx_t count) {
  const auto lvalues = UnifiedVectorFormat::GetData<T>(ldata);
  if constexpr (LEFT_FLAT && COMPARES_FLAT<T>) {
    if (ldata.validity.CannotHaveNull()) {
      CompareFlat(
        lvalues, [rvalue](idx_t) { return rvalue; }, result_data, count);
      return;
    }
  }
  if (ldata.validity.CanHaveNull()) {
    DistinctExecuteConstantRightLoop<T, OP, LEFT_FLAT, true>(
      lvalues, rvalue, result_data, *ldata.sel, count, ldata.validity);
  } else {
    DistinctExecuteConstantRightLoop<T, OP, LEFT_FLAT, false>(
      lvalues, rvalue, result_data, *ldata.sel, count, ldata.validity);
  }
}

template<typename T, typename OP>
static void DistinctExecuteConstant(const Vector& left, const Vector& right,
                                    Vector& result) {
  result.SetVectorType(VectorType::CONSTANT_VECTOR);
  auto ldata = ConstantVector::GetData<T>(left);
  auto rdata = ConstantVector::GetData<T>(right);
  auto result_data = ConstantVector::GetData<int8_t>(result);
  *result_data =
    OP::template Operation<T>(*ldata, *rdata, ConstantVector::IsNull(left),
                              ConstantVector::IsNull(right));
}

template<typename T, typename OP>
static void DistinctExecuteLoop(const UnifiedVectorFormat& ldata,
                                const UnifiedVectorFormat& rdata,
                                int8_t* result_data, idx_t count) {
  const auto lvalues = UnifiedVectorFormat::GetData<T>(ldata);
  const auto rvalues = UnifiedVectorFormat::GetData<T>(rdata);
  if constexpr (COMPARES_FLAT<T>) {
    if (!ldata.sel->IsSet() && !rdata.sel->IsSet() &&
        ldata.validity.CannotHaveNull() && rdata.validity.CannotHaveNull()) {
      CompareFlat(
        lvalues, [rvalues](idx_t i) { return rvalues[i]; }, result_data, count);
      return;
    }
  }
  DistinctExecuteGenericLoop<T, OP>(lvalues, rvalues, result_data, ldata.sel,
                                    rdata.sel, count, ldata.validity,
                                    rdata.validity);
}

template<typename T, typename OP>
static void DistinctExecute(const Vector& left, const Vector& right,
                            Vector& result, idx_t count) {
  if (left.GetVectorType() == VectorType::CONSTANT_VECTOR &&
      right.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    DistinctExecuteConstant<T, OP>(left, right, result);
  } else {
    UnifiedVectorFormat ldata, rdata;
    left.ToUnifiedFormat(ldata);
    right.ToUnifiedFormat(rdata);
    result.SetVectorType(VectorType::FLAT_VECTOR);
    auto result_data = FlatVector::GetDataMutable<int8_t>(result);
    if (right.GetVectorType() == VectorType::CONSTANT_VECTOR &&
        !ConstantVector::IsNull(right)) {
      const auto& rvalue = *UnifiedVectorFormat::GetData<T>(rdata);
      if (ldata.sel->IsSet()) {
        DistinctExecuteConstantRight<T, OP, false>(ldata, rvalue, result_data,
                                                   count);
      } else {
        DistinctExecuteConstantRight<T, OP, true>(ldata, rvalue, result_data,
                                                  count);
      }
    } else {
      DistinctExecuteLoop<T, OP>(ldata, rdata, result_data, count);
    }
  }
}

template<typename OP>
static bool TryPrimitiveDistinctComparatorExecute(const Vector& left,
                                                  const Vector& right,
                                                  Vector& result, idx_t count) {
  D_ASSERT(left.GetType().InternalType() == right.GetType().InternalType());
  return irs::ResolveOr<PrimitiveTypes::BoolAsByte>(
    left.GetType().InternalType(),
    [&]<typename T> IRS_FORCE_INLINE {
      DistinctExecute<T, OP>(left, right, result, count);
      return true;
    },
    [] { return false; });
}

void VectorOperations::DistinctComparatorFill(const Vector& left,
                                              const Vector& right,
                                              Vector& result, idx_t count) {
  D_ASSERT(result.GetType() == LogicalType::TINYINT);
  if (!TryPrimitiveDistinctComparatorExecute<duckdb::DistinctComparator>(
        left, right, result, count)) {
    result.SetVectorType(VectorType::FLAT_VECTOR);
    auto result_data = FlatVector::GetDataMutable<int8_t>(result);
    auto& sel = *FlatVector::IncrementalSelectionVector();
    OrderRows(left, right, result_data, sel, sel, count);
  }
  FlatVector::SetSize(result, count);
}

void VectorOperations::DistinctComparator(const Vector& left,
                                          const Vector& right, Vector& result) {
  const auto count = GetComparisonCount(left, right, "DistinctComparator");
  DistinctComparatorFill(left, right, result, count);
}

void VectorOperations::DistinctComparatorNullsFirstFill(const Vector& left,
                                                        const Vector& right,
                                                        Vector& result,
                                                        idx_t count) {
  if (TryPrimitiveDistinctComparatorExecute<
        duckdb::DistinctComparatorNullsFirst>(left, right, result, count)) {
    FlatVector::SetSize(result, count);
    return;
  }
  // run the NULLS LAST comparator, then flip the sign for NULL-involving rows
  // note that even for NULLS FIRST, ONLY the top-level is NULLS FIRST,
  // i.e. within structs we still use NULLS LAST semantics
  DistinctComparatorFill(left, right, result, count);
  result.Flatten();
  auto result_data = FlatVector::GetDataMutable<int8_t>(result);
  auto left_validity = left.Validity();
  auto right_validity = right.Validity();
  if (!left_validity.CanHaveNull() && !right_validity.CanHaveNull()) {
    return;
  }
  for (idx_t i = 0; i < count; i++) {
    bool left_null = !left_validity.IsValid(i);
    bool right_null = !right_validity.IsValid(i);
    if ((left_null || right_null) && !(left_null && right_null)) {
      result_data[i] = UnsafeNumericCast<int8_t>(-result_data[i]);
    }
  }
}

}  // namespace duckdb
