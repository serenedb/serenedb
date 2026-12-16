#include "iresearch/parser/constraints/foreign_key_constraint.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/common/limits.hpp"
#include "iresearch/parser/keyword_helper.hpp"

namespace duckdb {

ForeignKeyConstraint::ForeignKeyConstraint() : Constraint(ConstraintType::FOREIGN_KEY) {
}

ForeignKeyConstraint::ForeignKeyConstraint(std::vector<Identifier> pk_columns, std::vector<Identifier> fk_columns,
                                           ForeignKeyInfo info)
    : Constraint(ConstraintType::FOREIGN_KEY), pk_columns(std::move(pk_columns)), fk_columns(std::move(fk_columns)),
      info(std::move(info)) {
}

std::string ForeignKeyConstraint::ToString() const {
	if (info.type == ForeignKeyType::FK_TYPE_FOREIGN_KEY_TABLE ||
	    info.type == ForeignKeyType::FK_TYPE_SELF_REFERENCE_TABLE) {
		const bool has_schema = !info.schema.empty() && info.schema != DEFAULT_SCHEMA;
		const bool has_pk = !pk_columns.empty();
		return absl::StrCat("FOREIGN KEY (", absl::StrJoin(fk_columns, ", ", SQLIdentifierFormatter()),
		                    ") REFERENCES ", has_schema ? SQLIdentifier::ToString(info.schema) : "",
		                    has_schema ? "." : "", SQLIdentifier::ToString(info.table), has_pk ? "(" : "",
		                    absl::StrJoin(pk_columns, ", ", SQLIdentifierFormatter()), has_pk ? ")" : "");
	}

	return {};
}

std::unique_ptr<Constraint> ForeignKeyConstraint::Copy() const {
	return std::make_unique<ForeignKeyConstraint>(*this);
}

bool ForeignKeyConstraint::Equals(const Constraint &other) const {
	if (!Constraint::Equals(other)) {
		return false;
	}
	auto &foreign_key = other.Cast<ForeignKeyConstraint>();
	if (info.IsAppendConstraint() != foreign_key.info.IsAppendConstraint()) {
		return false;
	}
	if (!info.IsAppendConstraint()) {
		return true;
	}
	const auto default_schema = [](const Identifier &schema) {
		return schema.empty() || schema == DEFAULT_SCHEMA;
	};
	const bool same_schema =
	    default_schema(info.schema) ? default_schema(foreign_key.info.schema) : info.schema == foreign_key.info.schema;
	return same_schema && info.table == foreign_key.info.table && fk_columns == foreign_key.fk_columns &&
	       pk_columns == foreign_key.pk_columns;
}

} // namespace duckdb
