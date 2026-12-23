#include "iresearch/parser/constraints/check_constraint.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

CheckConstraint::CheckConstraint(std::unique_ptr<ParsedExpression> expression)
    : Constraint(ConstraintType::CHECK), expression(std::move(expression)) {
}

std::string CheckConstraint::ToString() const {
	return absl::StrCat("CHECK(", expression->ToString(), ")");
}

std::unique_ptr<Constraint> CheckConstraint::Copy() const {
	auto copy = std::make_unique<CheckConstraint>(expression->Copy());
	copy->constraint_name = constraint_name;
	copy->oid = oid;
	copy->validated = validated;
	return copy;
}

bool CheckConstraint::Equals(const Constraint &other) const {
	return Constraint::Equals(other) && ParsedExpression::Equals(expression, other.Cast<CheckConstraint>().expression);
}

void CheckConstraint::MarkStored() {
	expression->MarkStored();
}

} // namespace duckdb
