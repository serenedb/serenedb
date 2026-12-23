#include "iresearch/catalog/catalog_entry/scalar_macro_catalog_entry.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/table_macro_catalog_entry.hpp"
#include "iresearch/function/scalar_macro_function.hpp"
#include "iresearch/common/exception/catalog_exception.hpp"
#include "iresearch/common/fault_points.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/function/table_macro_function.hpp"
#include "iresearch/parser/expression/subquery_expression.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/parser/query_node.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

namespace {

void OwnTableNames(ParsedExpression &expression, const MacroFunction &function);

void OwnTableNames(QueryNode &node, const MacroFunction &function) {
	ParsedExpressionIterator::EnumerateQueryNodeChildren(
	    node, [&](std::unique_ptr<ParsedExpression> &child) { OwnTableNames(*child, function); },
	    [&](TableRef &ref) {
		    if (ref.type == TableReferenceType::BASE_TABLE) {
			    ref.Cast<BaseTableRef>().function_body = function;
		    }
	    });
}

void OwnTableNames(ParsedExpression &expression, const MacroFunction &function) {
	if (expression.GetExpressionClass() == ExpressionClass::SUBQUERY) {
		OwnTableNames(*expression.Cast<SubqueryExpression>().SubqueryMutable()->node, function);
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expression, [&](ParsedExpression &child) { OwnTableNames(child, function); });
}

void OwnTableNames(MacroFunction &function) {
	if (function.type == MacroType::TABLE_MACRO) {
		OwnTableNames(*function.Cast<TableMacroFunction>().query_node, function);
	} else {
		OwnTableNames(*function.Cast<ScalarMacroFunction>().expression, function);
	}
}

} // namespace

MacroCatalogEntry::MacroCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateMacroInfo &info)
    : FunctionEntry(
          (info.macros[0]->type == MacroType::SCALAR_MACRO ? CatalogType::MACRO_ENTRY : CatalogType::TABLE_MACRO_ENTRY),
          catalog, schema, info),
      macros(std::move(info.macros)), is_procedure(info.is_procedure) {
	this->temporary = info.temporary;
	this->internal = info.internal;
	this->dependencies = info.dependencies;
	this->comment = info.comment;
	this->tags = info.tags;
	this->permissions = info.permissions;
	if (catalog.IsSystemCatalog()) {
		return;
	}
	auto &manager = catalog.GetDatabase().GetDatabaseManager();
	bool entry_oid_taken = false;
	for (auto &macro : macros) {
		if (!macro->return_types.empty()) {
			OwnTableNames(*macro);
		}
		if (macro->oid) {
			manager.ClaimOid(macro->oid);
		} else if (entry_oid_taken && !info.oid) {
			macro->oid = manager.NextOid();
		} else {
			entry_oid_taken = true;
		}
	}
}

idx_t MacroCatalogEntry::OverloadOid(const MacroFunction &overload) const {
	return overload.oid ? overload.oid : oid;
}

const Permissions &MacroCatalogEntry::OverloadPermissions(const MacroFunction &overload) const {
	return overload.permissions.owner ? overload.permissions : permissions;
}

PrivilegeTarget MacroCatalogEntry::OverloadTarget(const MacroFunction &overload) const {
	return PrivilegeTarget::Overload(*this, OverloadPermissions(overload), OverloadOid(overload));
}

const Value &MacroCatalogEntry::OverloadComment(const MacroFunction &overload) const {
	return overload.oid ? overload.comment : comment;
}

optional_ptr<MacroFunction> MacroCatalogEntry::FindOverload(idx_t overload_oid) const {
	auto overload = absl::c_find_if(
	    macros, [&](const std::unique_ptr<MacroFunction> &macro) { return OverloadOid(*macro) == overload_oid; });
	return overload == macros.end() ? nullptr : overload->get();
}

std::vector<idx_t> MacroCatalogEntry::GetSubObjectOids() const {
	std::vector<idx_t> oids;
	for (auto &macro : macros) {
		if (macro->oid) {
			oids.push_back(macro->oid);
		}
	}
	return oids;
}

std::unique_ptr<MacroCatalogEntry> MacroCatalogEntry::Create(Catalog &catalog, SchemaCatalogEntry &schema,
                                                        CreateMacroInfo &info) {
	if (info.type == CatalogType::TABLE_MACRO_ENTRY) {
		return std::make_unique<TableMacroCatalogEntry>(catalog, schema, info);
	}
	return std::make_unique<ScalarMacroCatalogEntry>(catalog, schema, info);
}

ScalarMacroCatalogEntry::ScalarMacroCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateMacroInfo &info)
    : MacroCatalogEntry(catalog, schema, info) {
}

std::unique_ptr<CatalogEntry> ScalarMacroCatalogEntry::Copy(ClientContext &context) const {
	auto info_copy = GetInfo();
	auto &cast_info = info_copy->Cast<CreateMacroInfo>();
	auto result = std::make_unique<ScalarMacroCatalogEntry>(catalog, ParentSchema(context), cast_info);
	return std::move(result);
}

TableMacroCatalogEntry::TableMacroCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateMacroInfo &info)
    : MacroCatalogEntry(catalog, schema, info) {
}

std::unique_ptr<CatalogEntry> TableMacroCatalogEntry::Copy(ClientContext &context) const {
	auto info_copy = GetInfo();
	auto &cast_info = info_copy->Cast<CreateMacroInfo>();
	auto result = std::make_unique<TableMacroCatalogEntry>(catalog, ParentSchema(context), cast_info);
	return std::move(result);
}

std::unique_ptr<CreateInfo> MacroCatalogEntry::GetInfo() const {
	auto info = std::make_unique<CreateMacroInfo>(type);
	info->SetQualifiedName(GetQualifiedName(name));
	for (auto &function : macros) {
		info->macros.push_back(function->Copy());
	}
	info->is_procedure = is_procedure;
	info->dependencies = dependencies;
	info->comment = comment;
	info->tags = tags;
	info->permissions = permissions;
	return std::move(info);
}

std::unique_ptr<CatalogEntry> MacroCatalogEntry::AlterEntry(CatalogTransaction transaction, AlterInfo &info) {
	auto alter_overload = [&](idx_t overload_oid, auto &&alter) {
		auto altered = GetInfo();
		auto &altered_macros = altered->Cast<CreateMacroInfo>().macros;
		auto target = absl::c_find_if(altered_macros, [&](const std::unique_ptr<MacroFunction> &macro) {
			return OverloadOid(*macro) == overload_oid;
		});
		if (target == altered_macros.end()) {
			throw CatalogException("function with OID %llu does not exist", overload_oid);
		}
		alter(**target);
		return Create(catalog, ParentSchema(transaction), altered->Cast<CreateMacroInfo>());
	};
	if (info.type == AlterType::ALTER_PERMISSIONS && info.Cast<AlterPermissionsInfo>().overload_oid) {
		auto &grant = info.Cast<AlterPermissionsInfo>();
		return alter_overload(grant.overload_oid, [&](MacroFunction &overload) {
			if (!overload.permissions.owner) {
				overload.permissions = permissions;
			}
			grant.ApplyTo(overload.permissions, type, nullptr);
		});
	}
	if (info.type == AlterType::SET_COMMENT && info.Cast<SetCommentInfo>().overload_oid &&
	    info.Cast<SetCommentInfo>().overload_oid != oid) {
		auto &comment_info = info.Cast<SetCommentInfo>();
		return alter_overload(comment_info.overload_oid,
		                      [&](MacroFunction &overload) { overload.comment = comment_info.comment_value; });
	}
	if (info.type != AlterType::REPLACE_DEFINITION) {
		return CatalogEntry::AlterEntry(transaction, info);
	}
	auto &definition = info.Cast<ReplaceDefinitionInfo>().definition->Cast<CreateMacroInfo>();
	definition.permissions = permissions;
	const auto entry_overload =
	    absl::c_find_if(macros, [](const std::unique_ptr<MacroFunction> &macro) { return !macro->oid; });
	for (auto &function : definition.macros) {
		if (function->oid && info.bind_mode == AlterBindMode::SKIP_BINDING) {
			continue;
		}
		auto existing = absl::c_find_if(macros, [&](const std::unique_ptr<MacroFunction> &macro) {
			return macro->HasParameterTypes(function->ParameterTypes());
		});
		if (existing != macros.end()) {
			if ((*existing)->is_procedure != function->is_procedure) {
				auto extra_info = Exception::InitializeExtraInfo("WRONG_OBJECT_TYPE", optional_idx());
				extra_info["detail"] = absl::StrCat("\"", name.GetIdentifierName(), "\" is a ",
				                                    (*existing)->is_procedure ? "procedure" : "function", ".");
				throw CatalogException(extra_info, "cannot change routine kind");
			}
			function->permissions = (*existing)->permissions;
			if ((*existing)->oid || existing == entry_overload) {
				function->oid = (*existing)->oid;
				function->comment = (*existing)->comment;
				continue;
			}
			function->comment = comment;
		}
		if (function->oid || catalog.IsSystemCatalog() || info.bind_mode == AlterBindMode::SKIP_BINDING) {
			continue;
		}
		SDB_IF_FAILURE("overload_oid_unassigned") {
			continue;
		}
		function->oid = catalog.GetDatabase().GetDatabaseManager().NextOid();
	}
	auto replaced = definition.Copy();
	auto &replaced_macro = replaced->Cast<CreateMacroInfo>();
	replaced_macro.oid = oid;
	replaced_macro.comment = comment;
	replaced_macro.tags = tags;
	if (replaced_macro.type == CatalogType::MACRO_ENTRY) {
		return std::make_unique<ScalarMacroCatalogEntry>(catalog, ParentSchema(transaction), replaced_macro);
	}
	return std::make_unique<TableMacroCatalogEntry>(catalog, ParentSchema(transaction), replaced_macro);
}

std::string MacroCatalogEntry::ToSQL() const {
	auto create_info = GetInfo();
	create_info->StripCatalogQualification();
	return create_info->ToString();
}

} // namespace duckdb
