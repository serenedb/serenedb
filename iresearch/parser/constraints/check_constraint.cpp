#include "iresearch/parser/constraints/check_constraint.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

CheckConstraint::CheckConstraint(unique_ptr<ParsedExpression> expression)
    : Constraint(ConstraintType::CHECK), expression(std::move(expression)) {
}

string CheckConstraint::ToString() const {
	return absl::StrCat("CHECK(", expression->ToString(), ")");
}

unique_ptr<Constraint> CheckConstraint::Copy() const {
	auto copy = make_uniq<CheckConstraint>(expression->Copy());
	copy->constraint_name = constraint_name;
	copy->oid = oid;
	return copy;
}

bool CheckConstraint::Equals(const Constraint &other) const {
	return Constraint::Equals(other) && ParsedExpression::Equals(expression, other.Cast<CheckConstraint>().expression);
}

} // namespace duckdb
