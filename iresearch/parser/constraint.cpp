#include "iresearch/parser/constraint.hpp"

#include "iresearch/common/printer.hpp"
#include "iresearch/parser/constraints/foreign_key_constraint.hpp"

namespace duckdb {

Constraint::Constraint(ConstraintType type) : type(type) {
}

Constraint::~Constraint() {
}

bool Constraint::Equals(const Constraint &other) const {
	return type == other.type;
}

} // namespace duckdb
