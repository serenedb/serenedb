//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_expression.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/limits.hpp"
#include "iresearch/common/tree_delete.hpp"
#include "iresearch/parser/base_expression.hpp"
#include <vector>
#include "iresearch/parser/qualified_name.hpp"

#include <absl/hash/hash.h>

namespace duckdb {
class Deserializer;
class ParsedExpression;
class Serializer;

//! Lightweight const view of a ParsedExpression's direct children.
//! Stores up to INLINE_CAPACITY children on the stack; spills to heap beyond that.
//! Iterating yields const ParsedExpression& — read-only access, works on const expressions.
class ConstChildrenView {
public:
	static constexpr idx_t INLINE_CAPACITY = 8;

	ConstChildrenView() : count(0) {
	}
	ConstChildrenView(const ConstChildrenView &) = delete;
	ConstChildrenView &operator=(const ConstChildrenView &) = delete;
	ConstChildrenView(ConstChildrenView &&other) noexcept : count(other.count), overflow(std::move(other.overflow)) {
		if (count <= INLINE_CAPACITY) {
			for (idx_t i = 0; i < count; i++) {
				inline_storage[i] = other.inline_storage[i];
			}
		}
		other.count = 0;
	}

	void Append(const ParsedExpression &child) {
		if (count < INLINE_CAPACITY) {
			inline_storage[count] = &child;
		} else {
			if (overflow.empty()) {
				overflow.reserve(count + 8);
				for (idx_t i = 0; i < count; i++) {
					overflow.push_back(inline_storage[i]);
				}
			}
			overflow.push_back(&child);
		}
		count++;
	}

	struct iterator {
		const ParsedExpression **ptr;
		const ParsedExpression &operator*() const {
			return **ptr;
		}
		iterator &operator++() {
			++ptr;
			return *this;
		}
		bool operator!=(const iterator &other) const {
			return ptr != other.ptr;
		}
	};

	iterator begin() {
		auto *ptr = count <= INLINE_CAPACITY ? inline_storage : overflow.data();
		return {ptr};
	}
	iterator end() {
		auto *ptr = count <= INLINE_CAPACITY ? inline_storage : overflow.data();
		return {ptr + count};
	}

	idx_t size() const {
		return count;
	}
	bool empty() const {
		return count == 0;
	}

private:
	idx_t count;
	const ParsedExpression *inline_storage[INLINE_CAPACITY];
	std::vector<const ParsedExpression *> overflow;
};

//! Lightweight mutable view of a ParsedExpression's direct children (as owning-pointer references).
//! Stores up to INLINE_CAPACITY children on the stack; spills to heap beyond that.
//! Iterating yields unique_ptr<ParsedExpression>& — supports both reading and in-place replacement.
class ChildrenView {
public:
	static constexpr idx_t INLINE_CAPACITY = 8;

	ChildrenView() : count(0) {
	}
	ChildrenView(const ChildrenView &) = delete;
	ChildrenView &operator=(const ChildrenView &) = delete;
	ChildrenView(ChildrenView &&other) noexcept : count(other.count), overflow(std::move(other.overflow)) {
		if (count <= INLINE_CAPACITY) {
			for (idx_t i = 0; i < count; i++) {
				inline_storage[i] = other.inline_storage[i];
			}
		}
		other.count = 0;
	}

	void Append(std::unique_ptr<ParsedExpression> &child) {
		if (count < INLINE_CAPACITY) {
			inline_storage[count] = &child;
		} else {
			if (overflow.empty()) {
				overflow.reserve(count + 8);
				for (idx_t i = 0; i < count; i++) {
					overflow.push_back(inline_storage[i]);
				}
			}
			overflow.push_back(&child);
		}
		count++;
	}

	struct iterator {
		std::unique_ptr<ParsedExpression> **ptr;
		std::unique_ptr<ParsedExpression> &operator*() const {
			return **ptr;
		}
		iterator &operator++() {
			++ptr;
			return *this;
		}
		bool operator!=(const iterator &other) const {
			return ptr != other.ptr;
		}
	};

	iterator begin() {
		auto *ptr = count <= INLINE_CAPACITY ? inline_storage : overflow.data();
		return {ptr};
	}
	iterator end() {
		auto *ptr = count <= INLINE_CAPACITY ? inline_storage : overflow.data();
		return {ptr + count};
	}

	idx_t size() const {
		return count;
	}
	bool empty() const {
		return count == 0;
	}

private:
	idx_t count;
	std::unique_ptr<ParsedExpression> *inline_storage[INLINE_CAPACITY];
	std::vector<std::unique_ptr<ParsedExpression> *> overflow;
};

//!  The ParsedExpression class is a base class that can represent any expression
//!  part of a SQL statement.
/*!
 The ParsedExpression class is a base class that can represent any expression
 part of a SQL statement. This is, for example, a column reference in a SELECT
 clause, but also operators, aggregates or filters. The Expression is emitted by the parser and does not contain any
 information about bindings to the catalog or to the types. ParsedExpressions are transformed into regular Expressions
 in the Binder.
 */
class ParsedExpression : public BaseExpression {
public:
	//! Create an Expression
	ParsedExpression(ExpressionType type, ExpressionClass expression_class) : BaseExpression(type, expression_class) {
	}

public:
	bool IsAggregate() const override;
	bool IsWindow() const override;
	bool HasSubquery() const override;
	bool IsScalar() const override;
	bool HasParameter() const override;

	bool Equals(const BaseExpression &other) const override;
	virtual bool Equals(const ParsedExpression &other) const;
	template <typename H>
	friend H AbslHashValue(H state, const ParsedExpression &expr) {
		expr.HashTo(absl::HashState::Create(&state));
		return state;
	}
	virtual absl::HashState HashTo(absl::HashState state) const;
	hash_t Hash() const;
	idx_t CountNodes(idx_t limit = NumericLimits<idx_t>::Maximum()) const;

	//! True iff this expression appears as a function-call argument written
	//! with the `name := value` (or `name => value`) named-parameter syntax.
	//! Distinct from `alias` (which is also used for output-column labels and
	//! display, and so cannot reliably indicate the user's intent).
	bool IsNamedParameter() const {
		return is_named_parameter;
	}
	void SetNamedParameter(bool v = true) {
		is_named_parameter = v;
	}

	//! Create a copy of this expression
	virtual std::unique_ptr<ParsedExpression> Copy() const = 0;

	//! Returns a read-only view over all direct ParsedExpression children of this expression
	ConstChildrenView Children() const;
	//! Returns a mutable view over all direct ParsedExpression children (as unique_ptr references)
	ChildrenView ChildrenMutable();

	virtual void Serialize(Serializer &serializer) const;
	static std::unique_ptr<ParsedExpression> Deserialize(Deserializer &deserializer);

	//! Copies the base class properties (type, expression_class, alias, query_location) from other into this
	void CopyBase(const ParsedExpression &other);

	static bool Equals(const std::unique_ptr<ParsedExpression> &left, const std::unique_ptr<ParsedExpression> &right);
	static bool ListEquals(const std::vector<std::unique_ptr<ParsedExpression>> &left,
	                       const std::vector<std::unique_ptr<ParsedExpression>> &right);

protected:
	//! Set only by the parser for `name := value` / `name => value` argument
	//! syntax. Not serialized: the flag is consumed during binding (macro and
	//! scalar-function argument classification) and irrelevant after.
	bool is_named_parameter = false;
};

} // namespace duckdb
