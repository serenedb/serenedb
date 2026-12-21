#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/type_catalog_entry.hpp"
#include "iresearch/catalog/dependency_list.hpp"
#include "iresearch/common/extension_type_info.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/parser/constraints/check_constraint.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_data/domain_info.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression_binder/constant_binder.hpp"

namespace duckdb {

static void NameDomainConstraints(const Identifier &domain_name, std::vector<std::unique_ptr<Constraint>> &constraints) {
	irs::containers::NodeHashSet<std::string> names;
	for (auto &constraint : constraints) {
		const auto &name = constraint->constraint_name;
		if (!name.empty() && !names.insert(name).second) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_OBJECT),
			                ERR_MSG("constraint \"", name, "\" for domain \"", domain_name.GetIdentifierName(),
			                        "\" already exists"));
		}
	}
	for (auto &constraint : constraints) {
		if (!constraint->constraint_name.empty()) {
			continue;
		}
		auto base =
		    domain_name.GetIdentifierName() + (constraint->type == ConstraintType::CHECK ? "_check" : "_not_null");
		auto candidate = base;
		for (idx_t i = 1; names.contains(candidate); i++) {
			candidate = base + std::to_string(i);
		}
		names.insert(candidate);
		constraint->constraint_name = candidate;
	}
}

void Binder::QualifyUserFunctions(const SchemaCatalogEntry &home, DomainInfo &info) {
	if (info.default_value) {
		QualifyUserFunctions(home, *info.default_value);
	}
	for (auto &constraint : info.constraints) {
		if (constraint->type == ConstraintType::CHECK) {
			QualifyUserFunctions(home, *constraint->Cast<CheckConstraint>().expression);
		}
	}
}

void Binder::BindDomainInfo(SchemaCatalogEntry &schema, const Identifier &domain_name, DomainInfo &info,
                            const LogicalType &base_type, LogicalDependencyList &dependencies) {
	auto &catalog = schema.ParentCatalog();
	auto binder = CreateTableBinder(context, schema, this);
	SubDependency subdependency;
	auto add_dependency = [&](CatalogEntry &entry) {
		if (entry.internal || !CanDepend(catalog, entry.ParentCatalog())) {
			return;
		}
		LogicalDependency dependency(entry);
		if (subdependency.alter != AlterTableType::INVALID) {
			auto existing = dependencies.Set().find(dependency);
			if (existing != dependencies.Set().end() && existing->subdependencies.empty()) {
				return;
			}
			dependency.subdependencies.insert(subdependency);
		}
		dependencies.AddDependency(dependency);
	};
	binder->SetCatalogLookupCallback(add_dependency);

	auto transaction = catalog.GetCatalogTransaction(context);
	auto depend_on = [&](idx_t oid) {
		if (auto entry = catalog.LookupOwner(transaction, oid)) {
			add_dependency(*entry);
		}
	};
	if (info.base_domain_oid) {
		depend_on(info.base_domain_oid);
	} else {
		TypeCatalogEntry::ForEachUserType(base_type, depend_on);
	}

	if (info.default_value) {
		auto default_copy = info.default_value->Copy();
		if (default_copy->HasParameter()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_PARAMETER), ERR_MSG("DEFAULT values cannot contain parameters"));
		}
		ConstantBinder default_binder(*binder, context, "DEFAULT value");
		default_binder.target_type = base_type;
		auto bound = default_binder.Bind(default_copy);
		if (bound->IsFoldable()) {
			ExpressionExecutor::EvaluateScalar(context, *bound);
		}
	}

	NameDomainConstraints(domain_name, info.constraints);

	ColumnList columns;
	columns.AddColumn(ColumnDefinition(Identifier("value"), base_type));
	for (auto &constraint : info.constraints) {
		if (constraint->type == ConstraintType::CHECK) {
			if (constraint->Cast<CheckConstraint>().expression->HasParameter()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_PARAMETER),
				                ERR_MSG("CHECK expression cannot contain parameters"));
			}
			subdependency = SubDependency {AlterTableType::DROP_CONSTRAINT, Identifier(constraint->constraint_name)};
		}
		binder->BindConstraint(*constraint, domain_name, columns);
	}
}

std::vector<std::unique_ptr<BoundConstraint>> Binder::BindDomainConstraints(ClientContext &context,
                                                                  const SchemaCatalogEntry &schema,
                                                                  const Identifier &domain_name, const DomainInfo &info,
                                                                  const LogicalType &value_type) {
	auto binder = CreateTableBinder(context, schema);
	ColumnList columns;
	columns.AddColumn(ColumnDefinition(Identifier("value"), value_type));
	return binder->BindConstraints(info.constraints, domain_name, columns);
}

} // namespace duckdb
