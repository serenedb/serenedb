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

#pragma once

#include <span>

#include "iresearch/types/expression_type.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

class CastFunctionSet;
struct GetCastFunctionInput;

// VectorOperations contains a set of operations that operate on sets of
// vectors. In general, the operators must all have the same type, otherwise an
// exception is thrown. Note that the functions underneath use restrict
// pointers, hence the data that the vectors point to (and hence the vector
// themselves) should not be equal! For example, if you call the function Add(A,
// B, A) then an assertion will be triggered. Instead call AddInPlace(A, B)
// or Add(A, B, C)
struct VectorOperations {
  //===--------------------------------------------------------------------===//
  // In-Place Operators
  //===--------------------------------------------------------------------===//
  //! left += delta
  static void AddInPlace(Vector& left, int64_t delta);

  //===--------------------------------------------------------------------===//
  // NULL Operators
  //===--------------------------------------------------------------------===//
  //! result = IS NOT NULL(input)
  static void IsNotNull(const Vector& arg, Vector& result);
  //! result = IS NULL (input)
  static void IsNull(const Vector& input, Vector& result);
  // Returns whether or not arg vector has a NULL value
  static bool HasNull(const Vector& input);
  static bool HasNotNull(const Vector& input);
  //! Count the number of not-NULL values.
  static idx_t CountNotNull(const Vector& input);

  //===--------------------------------------------------------------------===//
  // Boolean Operations
  //===--------------------------------------------------------------------===//
  // result = left && right
  static void And(const Vector& left, const Vector& right, Vector& result);
  // result = left || right
  static void Or(const Vector& left, const Vector& right, Vector& result);
  // result = NOT(input)
  static void Not(const Vector& input, Vector& result);

  //===--------------------------------------------------------------------===//
  // Comparison Operations
  //===--------------------------------------------------------------------===//
  // result = left == right
  static void Equals(const Vector& left, const Vector& right, Vector& result);
  // result = left != right
  static void NotEquals(const Vector& left, const Vector& right,
                        Vector& result);
  // result = left > right
  static void GreaterThan(const Vector& left, const Vector& right,
                          Vector& result);
  // result = left >= right
  static void GreaterThanEquals(const Vector& left, const Vector& right,
                                Vector& result);
  // result = left < right
  static void LessThan(const Vector& left, const Vector& right, Vector& result);
  // result = left <= right
  static void LessThanEquals(const Vector& left, const Vector& right,
                             Vector& result);

  // result = -1 if left < right, 0 if left == right, 1 if left > right (stored
  // in int8_t TINYINT result vector) if inequality is set, then scalars inside
  // nested types will be compared with NULLS LAST semantics.
  static void Comparator(const Vector& left, const Vector& right,
                         Vector& result, const ExpressionType comp);
  // result = -1 if left < right, 0 if left == right, 1 if left > right; fills
  // exactly count rows (for select paths) if inequality is set, then scalars
  // inside nested types will be compared with NULLS LAST semantics.
  static void ComparatorFill(const Vector& left, const Vector& right,
                             Vector& result, idx_t count,
                             const ExpressionType comp);

  // result = A != B with nulls being equal
  static void DistinctFrom(const Vector& left, const Vector& right,
                           Vector& result);
  // result := A == B with nulls being equal
  static void NotDistinctFrom(const Vector& left, const Vector& right,
                              Vector& result);
  static void Compare(ExpressionType comparison, const Vector& left,
                      const Vector& right, Vector& result) {
    switch (comparison) {
      case ExpressionType::COMPARE_EQUAL:
        return Equals(left, right, result);
      case ExpressionType::COMPARE_NOTEQUAL:
        return NotEquals(left, right, result);
      case ExpressionType::COMPARE_LESSTHAN:
        return LessThan(left, right, result);
      case ExpressionType::COMPARE_GREATERTHAN:
        return GreaterThan(left, right, result);
      case ExpressionType::COMPARE_LESSTHANOREQUALTO:
        return LessThanEquals(left, right, result);
      case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
        return GreaterThanEquals(left, right, result);
      case ExpressionType::COMPARE_DISTINCT_FROM:
        return DistinctFrom(left, right, result);
      case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
        return NotDistinctFrom(left, right, result);
      default:
        ThrowUnsupportedComparison(comparison);
    }
  }
  // result := comparator(A, B) with nulls being maximal (NULLS LAST), returns
  // -1/0/1 as int8_t
  static void DistinctComparator(const Vector& left, const Vector& right,
                                 Vector& result);
  // DistinctComparator/NullsFirst variants that fill exactly count rows (for
  // select paths with SelectionVector)
  static void DistinctComparatorFill(const Vector& left, const Vector& right,
                                     Vector& result, idx_t count);
  static void DistinctComparatorNullsFirstFill(const Vector& left,
                                               const Vector& right,
                                               Vector& result, idx_t count);

  //===--------------------------------------------------------------------===//
  // Select Comparisons
  //===--------------------------------------------------------------------===//
  static idx_t Equals(const Vector& left, const Vector& right,
                      optional_ptr<const SelectionVector> sel, idx_t count,
                      optional_ptr<SelectionVector> true_sel,
                      optional_ptr<SelectionVector> false_sel,
                      optional_ptr<ValidityMask> null_mask = nullptr);
  static idx_t NotEquals(const Vector& left, const Vector& right,
                         optional_ptr<const SelectionVector> sel, idx_t count,
                         optional_ptr<SelectionVector> true_sel,
                         optional_ptr<SelectionVector> false_sel,
                         optional_ptr<ValidityMask> null_mask = nullptr);
  static idx_t GreaterThan(const Vector& left, const Vector& right,
                           optional_ptr<const SelectionVector> sel, idx_t count,
                           optional_ptr<SelectionVector> true_sel,
                           optional_ptr<SelectionVector> false_sel,
                           optional_ptr<ValidityMask> null_mask = nullptr);
  static idx_t GreaterThanEquals(
    const Vector& left, const Vector& right,
    optional_ptr<const SelectionVector> sel, idx_t count,
    optional_ptr<SelectionVector> true_sel,
    optional_ptr<SelectionVector> false_sel,
    optional_ptr<ValidityMask> null_mask = nullptr);
  static idx_t LessThan(const Vector& left, const Vector& right,
                        optional_ptr<const SelectionVector> sel, idx_t count,
                        optional_ptr<SelectionVector> true_sel,
                        optional_ptr<SelectionVector> false_sel,
                        optional_ptr<ValidityMask> null_mask = nullptr);
  static idx_t LessThanEquals(const Vector& left, const Vector& right,
                              optional_ptr<const SelectionVector> sel,
                              idx_t count,
                              optional_ptr<SelectionVector> true_sel,
                              optional_ptr<SelectionVector> false_sel,
                              optional_ptr<ValidityMask> null_mask = nullptr);

  // true := A != B with nulls being equal
  static idx_t DistinctFrom(const Vector& left, const Vector& right,
                            optional_ptr<const SelectionVector> sel,
                            idx_t count, optional_ptr<SelectionVector> true_sel,
                            optional_ptr<SelectionVector> false_sel);
  // true := A == B with nulls being equal
  static idx_t NotDistinctFrom(const Vector& left, const Vector& right,
                               optional_ptr<const SelectionVector> sel,
                               idx_t count,
                               optional_ptr<SelectionVector> true_sel,
                               optional_ptr<SelectionVector> false_sel);
  static idx_t Select(ExpressionType comparison, const Vector& left,
                      const Vector& right,
                      optional_ptr<const SelectionVector> sel, idx_t count,
                      optional_ptr<SelectionVector> true_sel,
                      optional_ptr<SelectionVector> false_sel,
                      optional_ptr<ValidityMask> null_mask = nullptr) {
    switch (comparison) {
      case ExpressionType::COMPARE_EQUAL:
        return Equals(left, right, sel, count, true_sel, false_sel, null_mask);
      case ExpressionType::COMPARE_NOTEQUAL:
        return NotEquals(left, right, sel, count, true_sel, false_sel,
                         null_mask);
      case ExpressionType::COMPARE_LESSTHAN:
        return LessThan(left, right, sel, count, true_sel, false_sel,
                        null_mask);
      case ExpressionType::COMPARE_GREATERTHAN:
        return GreaterThan(left, right, sel, count, true_sel, false_sel,
                           null_mask);
      case ExpressionType::COMPARE_LESSTHANOREQUALTO:
        return LessThanEquals(left, right, sel, count, true_sel, false_sel,
                              null_mask);
      case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
        return GreaterThanEquals(left, right, sel, count, true_sel, false_sel,
                                 null_mask);
      case ExpressionType::COMPARE_DISTINCT_FROM:
        return DistinctFrom(left, right, sel, count, true_sel, false_sel);
      case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
        return NotDistinctFrom(left, right, sel, count, true_sel, false_sel);
      default:
        ThrowUnsupportedComparison(comparison);
    }
  }
  // true := A > B with nulls being maximal
  static idx_t DistinctGreaterThan(
    const Vector& left, const Vector& right,
    optional_ptr<const SelectionVector> sel, idx_t count,
    optional_ptr<SelectionVector> true_sel,
    optional_ptr<SelectionVector> false_sel,
    optional_ptr<ValidityMask> null_mask = nullptr);
  // true := A >= B with nulls being maximal
  static idx_t DistinctGreaterThanEquals(
    const Vector& left, const Vector& right,
    optional_ptr<const SelectionVector> sel, idx_t count,
    optional_ptr<SelectionVector> true_sel,
    optional_ptr<SelectionVector> false_sel,
    optional_ptr<ValidityMask> null_mask = nullptr);
  // true := A < B with nulls being maximal
  static idx_t DistinctLessThan(const Vector& left, const Vector& right,
                                optional_ptr<const SelectionVector> sel,
                                idx_t count,
                                optional_ptr<SelectionVector> true_sel,
                                optional_ptr<SelectionVector> false_sel,
                                optional_ptr<ValidityMask> null_mask = nullptr);
  // true := A <= B with nulls being maximal
  static idx_t DistinctLessThanEquals(
    const Vector& left, const Vector& right,
    optional_ptr<const SelectionVector> sel, idx_t count,
    optional_ptr<SelectionVector> true_sel,
    optional_ptr<SelectionVector> false_sel,
    optional_ptr<ValidityMask> null_mask = nullptr);

  //===--------------------------------------------------------------------===//
  // Hash functions
  //===--------------------------------------------------------------------===//
  static constexpr hash_t kNullHash = 0xbf58476d1ce4e5b9;

  static void Hash(std::span<const Vector> columns, Vector& hashes,
                   idx_t count);
  static void Hash(std::span<const Vector> columns, Vector& hashes,
                   const SelectionVector& rsel, idx_t count);
  static void Hash(const Vector& input, Vector& hashes, idx_t count);
  static void Hash(const Vector& input, Vector& hashes,
                   const SelectionVector& rsel, idx_t count);
  static void Hash(const Vector& input, Vector& hashes) {
    Hash(input, hashes, input.size());
  }
  //! Hashes values that aren't those of a vector; their type isn't nested
  static void Hash(PhysicalType type, const_data_ptr_t values, idx_t count,
                   hash_t* hashes);
  //! Whether a value of this type adds its own hash to that of its row, so that
  //! a column of its hashes can take its place. A number adds itself
  static bool AddsItsHashToRow(const LogicalType& type);
  static bool HashIdentifies(PhysicalType type);
  static bool HashGivesValue(PhysicalType type);
  static void Unhash(const hash_t* hashes, idx_t count, Vector& values);

  //===--------------------------------------------------------------------===//
  // Generate functions
  //===--------------------------------------------------------------------===//
  static void GenerateSequence(Vector& result, idx_t count,
                               const SelectionVector& sel, int64_t start = 0,
                               int64_t increment = 1);
  //===--------------------------------------------------------------------===//
  // Helpers
  //===--------------------------------------------------------------------===//
  //! Cast the data from the source type to the target type. Any elements that
  //! could not be converted are turned into NULLs. If any elements cannot be
  //! converted, returns false and fills in the error_message. If no error
  //! message is provided, an exception is thrown instead.
  static bool TryCast(CastFunctionSet& set, GetCastFunctionInput& input,
                      Vector& source, Vector& result, idx_t count,
                      std::string* error_message, bool strict = false,
                      const bool nullify_parent = false);
  static bool DefaultTryCast(Vector& source, Vector& result, idx_t count,
                             std::string* error_message, bool strict = false);
  static bool TryCast(ClientContext& context, Vector& source, Vector& result,
                      idx_t count, std::string* error_message,
                      bool strict = false, const bool nullify_parent = false);
  //! Cast the data from the source type to the target type. Throws an exception
  //! if the cast fails.
  static void Cast(ClientContext& context, Vector& source, Vector& result,
                   idx_t count, bool strict = false) {
    VectorOperations::TryCast(context, source, result, count, nullptr, strict);
  }
  static void DefaultCast(Vector& source, Vector& result, idx_t count,
                          bool strict = false) {
    VectorOperations::DefaultTryCast(source, result, count, nullptr, strict);
  }

  // Copy the data of <source> to the target vector
  static void Copy(const Vector& source, Vector& target, idx_t source_count,
                   idx_t source_offset, idx_t target_offset);
  static void Copy(const Vector& source, Vector& target,
                   const SelectionVector& sel, idx_t source_count,
                   idx_t source_offset, idx_t target_offset);

  // Copy the data of <source> to the target location, setting null values to
  // NullValue<T>. Used to store data without separate NULL mask.
  static void WriteToStorage(const Vector& source, data_ptr_t target);
};

}  // namespace duckdb
