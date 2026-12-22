//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/expression_map.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/planner/expression.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"

#include <functional>
#include <type_traits>
#include <utility>
#include <vector>

namespace duckdb {

template <class T>
class ExpressionKey {
public:
	explicit ExpressionKey(const std::type_identity_t<T> &expr) : ExpressionKey(expr, expr.Hash()) {
	}
	ExpressionKey(const std::type_identity_t<T> &expr, hash_t hash) : expr(expr), hash(hash) {
	}

	const T &Get() const {
		return expr;
	}
	hash_t Hash() const {
		return hash;
	}

	friend bool operator==(const ExpressionKey &lhs, const ExpressionKey &rhs) {
		return &lhs.Get() == &rhs.Get() || (lhs.hash == rhs.hash && lhs.Get().Equals(rhs.Get()));
	}
	template <typename H>
	friend H AbslHashValue(H state, const ExpressionKey &key) {
		return H::combine(std::move(state), key.hash);
	}

private:
	std::reference_wrapper<const T> expr;
	hash_t hash;
};

ExpressionKey(const Expression &) -> ExpressionKey<Expression>;
ExpressionKey(const Expression &, hash_t) -> ExpressionKey<Expression>;
ExpressionKey(const ParsedExpression &) -> ExpressionKey<ParsedExpression>;
ExpressionKey(const ParsedExpression &, hash_t) -> ExpressionKey<ParsedExpression>;

template <typename T>
using expression_map_t = irs::containers::NodeHashMap<ExpressionKey<Expression>, T>;

using expression_set_t = irs::containers::FlatHashSet<ExpressionKey<Expression>>;

template <typename T>
using parsed_expression_map_t = irs::containers::NodeHashMap<ExpressionKey<ParsedExpression>, T>;

template <class T, class V>
class SubexpressionMap {
public:
	V &operator[](const T &expr) {
		const auto nodes = expr.CountNodes();
		if (nodes > largest_key) {
			largest_key = nodes;
			key_sizes.resize(nodes + 1);
		}
		key_sizes[nodes] = true;
		return entries[ExpressionKey<T>(expr)];
	}

	optional_ptr<V> Find(const T &expr) {
		const auto nodes = expr.CountNodes(largest_key);
		if (nodes > largest_key || !key_sizes[nodes]) {
			return nullptr;
		}
		const auto entry = entries.find(ExpressionKey<T>(expr));
		return entry == entries.end() ? nullptr : &entry->second;
	}

	bool IsLargerThanKeys(const T &expr) const {
		return expr.CountNodes(largest_key) > largest_key;
	}

	const auto &Entries() const {
		return entries;
	}

private:
	irs::containers::NodeHashMap<ExpressionKey<T>, V> entries;
	idx_t largest_key = 0;
	std::vector<bool> key_sizes;
};

} // namespace duckdb
