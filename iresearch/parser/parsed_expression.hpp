//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_expression.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <absl/container/inlined_vector.h>

#include "iresearch/common/name_lookup.hpp"
#include "iresearch/common/tree_delete.hpp"
#include "iresearch/parser/base_expression.hpp"
#include <cstdint>
#include <limits>
#include <memory>
#include <vector>
#include "iresearch/parser/qualified_name.hpp"

namespace duckdb {

class Deserializer;
class ParsedExpression;
class Serializer;

template <typename Child>
class ChildrenOf {
public:
	struct Iterator {
		Child *const *position;

		Child &operator*() const {
			return **position;
		}
		Iterator &operator++() {
			++position;
			return *this;
		}
		bool operator==(const Iterator &) const = default;
	};

	void Append(Child &child) {
		children.push_back(&child);
	}
	Iterator begin() const {
		return {children.data()};
	}
	Iterator end() const {
		return {children.data() + children.size()};
	}
	idx_t size() const {
		return children.size();
	}
	bool empty() const {
		return children.empty();
	}

private:
	absl::InlinedVector<Child *, 8> children;
};

using ConstChildrenView = ChildrenOf<const ParsedExpression>;
using ChildrenView = ChildrenOf<std::unique_ptr<ParsedExpression>>;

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
	hash_t Hash() const;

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
	static bool NamedListEquals(const std::vector<std::unique_ptr<ParsedExpression>> &left,
	                            const std::vector<std::unique_ptr<ParsedExpression>> &right);

	NameCase CaseOfPart(size_t part) const {
		return part < std::numeric_limits<uint16_t>::digits && (any_case & 1 << part) != 0 ? NameCase::Any
		                                                                                  : NameCase::Exact;
	}
	void SetExact(size_t parts) {
		any_case = parts < std::numeric_limits<uint16_t>::digits ? any_case >> parts << parts : 0;
	}

	static constexpr uint32_t kNodeBits = 24;
	static constexpr uint32_t kScopeBits = 8;

	uint16_t any_case = 0;
	uint32_t node : kNodeBits = 0;
	uint32_t scope : kScopeBits = 0;

protected:
	hash_t NodeHash() const override;
};

} // namespace duckdb
