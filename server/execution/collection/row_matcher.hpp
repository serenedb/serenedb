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
#include "iresearch/types/logical_type.hpp"

namespace duckdb {

class Vector;
class DataChunk;
class TupleDataLayout;
struct TupleDataVectorFormat;
struct SelectionVector;
struct MatchFunction;

using match_function_t =
  idx_t (*)(Vector& lhs_vector, const TupleDataVectorFormat& lhs_format,
            SelectionVector& sel, const idx_t count,
            const TupleDataLayout& rhs_layout, Vector& rhs_row_locations,
            const idx_t col_idx, std::span<const MatchFunction> child_functions,
            SelectionVector* no_match_sel, idx_t& no_match_count);

struct MatchFunction {
  match_function_t function;
  std::vector<MatchFunction> child_functions;
};

struct RowMatcher {
 public:
  using Predicates = std::vector<ExpressionType>;

  //! Initializes the RowMatcher, filling match_functions using layout and
  //! equality_predicates If columns is empty, we assume column indices 0, 1, 2,
  //! etc.
  void Initialize(const bool no_match_sel, const TupleDataLayout& layout,
                  std::span<const ExpressionType> predicates,
                  std::vector<column_t> columns = {});

 public:
  //! Given a DataChunk on the LHS, on which we've called
  //! TupleDataCollection::ToUnifiedFormat, we match it with rows on the RHS,
  //! according to the given layout and locations. Initially, 'sel' has 'count'
  //! entries which point to what needs to be compared. After matching is done,
  //! this returns how many matching entries there are, which 'sel' is modified
  //! to point to
  idx_t Match(DataChunk& lhs,
              std::span<const TupleDataVectorFormat> lhs_formats,
              SelectionVector& sel, idx_t count, Vector& rhs_row_locations,
              SelectionVector* no_match_sel, idx_t& no_match_count);

 private:
  //! Gets the templated match function for a given column
  MatchFunction GetMatchFunction(const bool no_match_sel,
                                 const LogicalType& type,
                                 const ExpressionType predicate);
  template<bool NO_MATCH_SEL>
  MatchFunction GetMatchFunction(const LogicalType& type,
                                 const ExpressionType predicate);
  template<bool NO_MATCH_SEL, typename T>
  MatchFunction GetMatchFunction(const ExpressionType predicate);
  template<bool NO_MATCH_SEL>
  MatchFunction GetStructMatchFunction(const LogicalType& type,
                                       const ExpressionType predicate);
  template<bool NO_MATCH_SEL>
  MatchFunction GetNestedMatchFunction(const ExpressionType predicate);

 private:
  optional_ptr<const TupleDataLayout> rhs_layout;
  std::vector<column_t> columns;
  std::vector<MatchFunction> match_functions;
  std::vector<LogicalType> rhs_types;
};

}  // namespace duckdb
