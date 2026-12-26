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

#include "iresearch/optimizer/column_binding_replacer.hpp"

namespace duckdb {

struct DelimCandidate;

//! The Deliminator optimizer traverses the logical operator tree and removes
//! any redundant DelimGets/DelimJoins
class Deliminator {
 public:
  explicit Deliminator(ClientContext& context);
  //! Perform DelimJoin elimination
  std::unique_ptr<LogicalOperator> Optimize(
    std::unique_ptr<LogicalOperator> op);

 private:
  //! Finds DelimJoins and their corresponding DelimGets
  void FindCandidates(std::unique_ptr<LogicalOperator>& op,
                      std::vector<DelimCandidate>& candidates);
  void FindJoinWithDelimGet(std::unique_ptr<LogicalOperator>& op,
                            DelimCandidate& candidate, idx_t depth = 0);
  //! Whether the DelimJoin is selective
  bool HasSelection(const LogicalOperator& delim_join);
  //! Remove joins with a DelimGet
  bool RemoveJoinWithDelimGet(LogicalComparisonJoin& delim_join,
                              const idx_t delim_get_count,
                              std::unique_ptr<LogicalOperator>& join,
                              bool& all_equality_conditions);
  bool RemoveInequalityJoinWithDelimGet(
    LogicalComparisonJoin& delim_join, const idx_t delim_get_count,
    std::unique_ptr<LogicalOperator>& join,
    const std::vector<ReplacementBinding>& replacement_bindings);
  void TrySwitchSingleToLeft(LogicalComparisonJoin& delim_join);

 private:
  ClientContext& context;
  optional_ptr<LogicalOperator> root;
};

}  // namespace duckdb
