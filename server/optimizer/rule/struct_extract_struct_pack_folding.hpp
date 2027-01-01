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

#include "server/optimizer/rule.hpp"

namespace duckdb {

//! Fold struct_extract(struct_pack(c0, c1, ...), key) to the bound child
//! expression for `key`. This keeps table subscript forms (e.g. alias['col'])
//! from materializing full-row structs, restoring column pruning for scans.
class StructExtractStructPackFoldingRule final : public Rule {
 public:
  constexpr StructExtractStructPackFoldingRule() : Rule{kPattern} {}

  std::unique_ptr<Expression> Apply(ExpressionRewriter& rewriter,
                                    LogicalOperator& op,
                                    ExpressionBindings& bindings,
                                    bool& changes_made,
                                    bool is_root) const final;

 private:
  // a bracket subscript on a struct binds to the "array_extract" overload -
  // fold both the same way
  static constexpr std::string_view kFunctions[] = {"struct_extract",
                                                    "array_extract"};
  static constexpr std::string_view kStruct[] = {"struct_pack"};
  static constexpr ExpressionPattern kArguments[] = {
    {.classes = Classes(ExpressionClass::BOUND_FUNCTION), .functions = kStruct},
    {},
  };
  static constexpr ExpressionPattern kPattern{
    .classes = Classes(ExpressionClass::BOUND_FUNCTION),
    .functions = kFunctions,
    .children = kArguments,
    .match = ExpressionPattern::Children::All,
  };
};

}  // namespace duckdb
