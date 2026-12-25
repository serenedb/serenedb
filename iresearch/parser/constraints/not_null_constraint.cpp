#include "iresearch/parser/constraints/not_null_constraint.hpp"

#include "iresearch/common/helper.hpp"

namespace duckdb {

NotNullConstraint::NotNullConstraint(LogicalIndex index) : Constraint(ConstraintType::NOT_NULL), index(index) {
}

NotNullConstraint::~NotNullConstraint() = default;

std::string NotNullConstraint::ToString() const {
	return "NOT NULL";
}

std::unique_ptr<Constraint> NotNullConstraint::Copy() const {
	auto result = std::make_unique<NotNullConstraint>(index);
	result->constraint_name = constraint_name;
	result->oid = oid;
	result->validated = validated;
	return std::move(result);
}

} // namespace duckdb
