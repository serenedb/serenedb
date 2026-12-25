#include "iresearch/parser/constraint.hpp"

#include "iresearch/common/printer.hpp"
#include "iresearch/parser/constraints/foreign_key_constraint.hpp"
#include "iresearch/parser/keyword_helper.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

Constraint::Constraint(ConstraintType type) : type(type) {
}

Constraint::~Constraint() = default;

std::string Constraint::NameToString() const {
	return constraint_name.empty() ? std::string()
	                               : absl::StrCat("CONSTRAINT ", SQLIdentifier::ToString(constraint_name), " ");
}

bool Constraint::Equals(const Constraint &other) const {
	return type == other.type;
}

} // namespace duckdb
