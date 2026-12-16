#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/parsed_data/create_type_info.hpp"
#include "iresearch/parser/constraints/check_constraint.hpp"
#include "iresearch/parser/constraints/not_null_constraint.hpp"
#include "iresearch/parser/parsed_data/alter_domain_info.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"

namespace duckdb {

static std::unique_ptr<Constraint> ConstraintFromEntry(ColumnConstraintEntry &entry) {
	if (entry.constraint_name == "NotNullConstraint") {
		auto constraint = std::make_unique<NotNullConstraint>(LogicalIndex(0));
		constraint->constraint_name = std::move(entry.constraint_type_info.name);
		return constraint;
	} else if (entry.constraint_name == "CheckConstraint") {
		return std::move(entry.constraint);
	} else {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("unexpected domain constraint ", entry.constraint_name));
	}
}

std::unique_ptr<CreateStatement>
PEGTransformerFactory::TransformCreateDomainStmt(PEGTransformer &transformer, const QualifiedName &qualified_name,
                                                 const bool &has_as, const LogicalType &type,
                                                 std::optional<std::vector<ColumnConstraintEntry>> domain_clause) {
	auto info = std::make_unique<CreateTypeInfo>();
	info->SetQualifiedName(qualified_name);
	info->on_conflict = OnCreateConflict::ERROR_ON_CONFLICT;
	info->type = type;
	info->domain_info = std::make_unique<DomainInfo>();
	auto &domain = *info->domain_info;

	bool has_collation = false;
	bool has_explicit_null = false;
	if (domain_clause) {
		for (auto &entry : *domain_clause) {
			if (entry.constraint_name == "DefaultValue") {
				if (domain.default_value) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("multiple default expressions"));
				}
				domain.default_value = std::move(entry.expression);
			} else if (entry.constraint_name == "ColumnCollation") {
				if (has_collation) {
					THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("multiple COLLATE clauses not allowed"));
				}
				has_collation = true;
				info->collation = entry.expression->Cast<ConstantExpression>().GetLiteral().ToValue().ToString();
			} else if (entry.constraint_name == "NotNullConstraint") {
				if (entry.constraint_type_info.type != ConstraintType::NOT_NULL) {
					has_explicit_null = true;
					continue;
				}
				domain.constraints.push_back(ConstraintFromEntry(entry));
			} else if (entry.constraint_name == "CheckConstraint") {
				domain.constraints.push_back(ConstraintFromEntry(entry));
			} else {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("unexpected domain clause"));
			}
		}
	}
	if (has_explicit_null && domain.IsNotNull()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("conflicting NULL/NOT NULL constraints"));
	}

	auto result = std::make_unique<CreateStatement>();
	result->info = std::move(info);
	return result;
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAddDomainConstraint(PEGTransformer &transformer,
                                                                          ColumnConstraintEntry domain_constraint,
                                                                          const std::optional<bool> &not_valid) {
	if (domain_constraint.constraint_name == "NotNullConstraint" &&
	    domain_constraint.constraint_type_info.type != ConstraintType::NOT_NULL) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("a domain constraint must be NOT NULL or CHECK"));
	}
	auto constraint = ConstraintFromEntry(domain_constraint);
	if (constraint->type == ConstraintType::NOT_NULL) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("ALTER DOMAIN ... ADD CONSTRAINT ... NOT NULL is not supported"));
	}
	if (!(not_valid && *not_valid)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("ALTER DOMAIN ... ADD CONSTRAINT without NOT VALID is not supported"));
	}
	constraint->validated = false;
	auto result = std::make_unique<AlterDomainInfo>(AlterDomainType::ADD_CONSTRAINT, AlterEntryData());
	result->constraint = std::move(constraint);
	return std::move(result);
}

ColumnConstraintEntry
PEGTransformerFactory::TransformNamedDomainConstraint(PEGTransformer &transformer,
                                                      const Identifier &constraint_name_clause,
                                                      ColumnConstraintEntry column_constraint_element) {
	return TransformNamedColumnConstraint(transformer, constraint_name_clause, std::move(column_constraint_element));
}

} // namespace duckdb
