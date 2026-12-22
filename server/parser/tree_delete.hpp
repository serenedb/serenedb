//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/tree_delete.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/system/winapi.hpp"

#include <memory>

namespace duckdb {

class Expression;
class LogicalOperator;
class ParsedExpression;
class QueryNode;
class TableRef;

DUCKDB_API void DeleteTree(Expression *node) noexcept;
DUCKDB_API void DeleteTree(LogicalOperator *node) noexcept;
DUCKDB_API void DeleteTree(ParsedExpression *node) noexcept;
DUCKDB_API void DeleteTree(QueryNode *node) noexcept;
DUCKDB_API void DeleteTree(TableRef *node) noexcept;

template <class NODE>
struct TreeDelete {
	constexpr TreeDelete() noexcept = default;

	template <class DERIVED>
	TreeDelete(const std::default_delete<DERIVED> &) noexcept {
	}

	void operator()(NODE *node) const noexcept {
		DeleteTree(node);
	}
};

} // namespace duckdb

template <>
struct std::default_delete<duckdb::Expression> : duckdb::TreeDelete<duckdb::Expression> {
	using TreeDelete::TreeDelete;
};

template <>
struct std::default_delete<duckdb::LogicalOperator> : duckdb::TreeDelete<duckdb::LogicalOperator> {
	using TreeDelete::TreeDelete;
};

template <>
struct std::default_delete<duckdb::ParsedExpression> : duckdb::TreeDelete<duckdb::ParsedExpression> {
	using TreeDelete::TreeDelete;
};

template <>
struct std::default_delete<duckdb::QueryNode> : duckdb::TreeDelete<duckdb::QueryNode> {
	using TreeDelete::TreeDelete;
};

template <>
struct std::default_delete<duckdb::TableRef> : duckdb::TreeDelete<duckdb::TableRef> {
	using TreeDelete::TreeDelete;
};
