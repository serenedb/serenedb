#include "iresearch/parser/parsed_data/alter_domain_info.hpp"

#include "iresearch/common/sql_identifier.hpp"
#include "iresearch/parser/constraints/check_constraint.hpp"

namespace duckdb {

std::unique_ptr<AlterInfo> AlterDomainInfo::Copy() const {
	auto result = std::make_unique<AlterDomainInfo>(alter_domain_type, GetAlterEntryData());
	result->default_value = default_value ? default_value->Copy() : nullptr;
	result->constraint = constraint ? constraint->Copy() : nullptr;
	result->constraint_name = constraint_name;
	result->new_constraint_name = new_constraint_name;
	result->constraint_if_exists = constraint_if_exists;
	result->new_name = new_name;
	return std::move(result);
}

std::string AlterDomainInfo::ToString() const {
	std::string result = "ALTER DOMAIN " + GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA);
	switch (alter_domain_type) {
	case AlterDomainType::SET_DEFAULT:
		result += " SET DEFAULT " + default_value->ToString();
		break;
	case AlterDomainType::DROP_DEFAULT:
		result += " DROP DEFAULT";
		break;
	case AlterDomainType::DROP_NOT_NULL:
		result += " DROP NOT NULL";
		break;
	case AlterDomainType::ADD_CONSTRAINT:
		result += " ADD";
		if (!constraint->constraint_name.empty()) {
			result += " CONSTRAINT " + SQLIdentifier::ToString(constraint->constraint_name);
		}
		result += " " + constraint->Cast<CheckConstraint>().ToString() + " NOT VALID";
		break;
	case AlterDomainType::DROP_CONSTRAINT:
		result += " DROP CONSTRAINT ";
		if (constraint_if_exists) {
			result += "IF EXISTS ";
		}
		result += SQLIdentifier::ToString(constraint_name);
		break;
	case AlterDomainType::RENAME_CONSTRAINT:
		result += " RENAME CONSTRAINT " + SQLIdentifier::ToString(constraint_name) + " TO " +
		          SQLIdentifier::ToString(new_constraint_name);
		break;
	case AlterDomainType::RENAME:
		result += " RENAME TO " + SQLIdentifier::ToString(new_name);
		break;
	}
	return result + ";";
}

} // namespace duckdb
