//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/rule/struct_extract_struct_pack_folding.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/optimizer/rule.hpp"

namespace duckdb {

//! Fold struct_extract(struct_pack(c0, c1, ...), key) to the bound child expression for `key`.
//! This keeps table subscript forms (e.g. alias['col']) from materializing full-row structs,
//! restoring column pruning for scans.
class StructExtractStructPackFoldingRule : public Rule {
public:
	StructExtractStructPackFoldingRule();

	std::unique_ptr<Expression> Apply(ExpressionRewriter &rewriter, LogicalOperator &op,
	                                  std::vector<std::reference_wrapper<Expression>> &bindings, bool &changes_made,
	                                  bool is_root) const override;
};

} // namespace duckdb
