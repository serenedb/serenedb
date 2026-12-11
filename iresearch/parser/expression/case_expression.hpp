//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/expression/case_expression.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/common/vector.hpp"

namespace duckdb {

struct CaseCheck {
	unique_ptr<ParsedExpression> when_expr;
	unique_ptr<ParsedExpression> then_expr;

	void Serialize(Serializer &serializer) const;
	static CaseCheck Deserialize(Deserializer &deserializer);
};

//! The CaseExpression represents a CASE expression in the query
class CaseExpression : public ParsedExpression {
public:
	static constexpr const ExpressionClass TYPE = ExpressionClass::CASE;

public:
	DUCKDB_API CaseExpression();

public:
	const vector<CaseCheck> &CaseChecks() const {
		return case_checks;
	}
	const ParsedExpression &Else() const {
		return *else_expr;
	}
	vector<CaseCheck> &CaseChecksMutable() {
		return case_checks;
	}
	unique_ptr<ParsedExpression> &ElseMutable() {
		return else_expr;
	}
	const unique_ptr<ParsedExpression> &Operand() const {
		return operand;
	}
	unique_ptr<ParsedExpression> &OperandMutable() {
		return operand;
	}

public:
	string ToString() const override;

	bool Equals(const ParsedExpression &other) const override;

	unique_ptr<ParsedExpression> Copy() const override;

	void Serialize(Serializer &serializer) const override;
	static unique_ptr<ParsedExpression> Deserialize(Deserializer &deserializer);

public:
	template <class T, class BASE>
	static string ToString(const T &entry, optional_ptr<const BASE> operand = nullptr) {
		return absl::StrCat("CASE ", operand ? operand->ToString() : "",
		                    absl::StrJoin(entry.CaseChecks(), "",
		                                  [](std::string *out, const auto &check) {
			                                  absl::StrAppend(out, " WHEN (", check.when_expr->ToString(), ") THEN (",
			                                                  check.then_expr->ToString(), ")");
		                                  }),
		                    " ELSE ", entry.Else().ToString(), " END");
	}

private:
	vector<CaseCheck> case_checks;
	unique_ptr<ParsedExpression> else_expr;
	unique_ptr<ParsedExpression> operand;
};
} // namespace duckdb
