#include "server/parser/constraint.hpp"

#include "iresearch/utils/system/printer.hpp"
#include "server/parser/constraints/foreign_key.hpp"

namespace duckdb {

Constraint::Constraint(ConstraintType type) : type(type) {
}

Constraint::~Constraint() {
}

bool Constraint::Equals(const Constraint &other) const {
	return type == other.type;
}

} // namespace duckdb
