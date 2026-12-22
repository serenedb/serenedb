#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/macro_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "iresearch/function/function_set.hpp"
#include "iresearch/catalog/permissions.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parser/parsed_data/parse_info.hpp"
#include "iresearch/planner/binder.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

template <class T>
static bool AnyTakes(const FunctionSet<T> &functions, const std::vector<LogicalType> &types) {
	return absl::c_any_of(functions.functions, [&](const std::shared_ptr<const T> &function) {
		std::vector<LogicalType> parameters;
		for (auto &parameter : function->GetSignature().GetParameters()) {
			if (!parameter.IsVariadic()) {
				parameters.push_back(parameter.GetType());
			}
		}
		return parameters == types;
	});
}

static bool TakesParameterTypes(const CatalogEntry &entry, const std::vector<LogicalType> &types) {
	switch (entry.type) {
	case CatalogType::SCALAR_FUNCTION_ENTRY:
		return AnyTakes(entry.Cast<ScalarFunctionCatalogEntry>().functions, types);
	case CatalogType::AGGREGATE_FUNCTION_ENTRY:
		return AnyTakes(entry.Cast<AggregateFunctionCatalogEntry>().functions, types);
	case CatalogType::TABLE_FUNCTION_ENTRY:
		return AnyTakes(entry.Cast<TableFunctionCatalogEntry>().functions, types);
	case CatalogType::MACRO_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY:
		return absl::c_any_of(entry.Cast<MacroCatalogEntry>().macros,
		                      [&](const std::unique_ptr<MacroFunction> &macro) { return macro->HasParameterTypes(types); });
	default:
		return false;
	}
}

optional_ptr<CatalogEntry> Binder::BindRoutine(const QualifiedName &name, RoutineReference &routine, AclMode use,
                                               OnEntryNotFound if_not_found, CatalogType type, bool every_overload,
                                               bool named_by_statement) {
	for (auto &parameter : routine.func_parameters) {
		BindLogicalType(parameter);
	}
	auto &routine_name = name.Name().GetIdentifierName();
	const auto kind_keyword = [&]() {
		return absl::AsciiStrToLower(ParseInfo::RoutineKeyword(routine.include_functions, routine.include_procedures));
	};
	optional_ptr<CatalogEntry> entry;
	optional_ptr<CatalogEntry> shadowed;
	for (auto kind : {CatalogType::MACRO_ENTRY, CatalogType::TABLE_MACRO_ENTRY, CatalogType::PRAGMA_FUNCTION_ENTRY}) {
		if (type == CatalogType::MACRO_ENTRY || kind == type) {
			auto found =
			    entry_retriever.Find(AclMode::NoRights, EntryLookupInfo(kind, name), OnEntryNotFound::RETURN_NULL);
			entry = found.entry;
			shadowed = found.shadowed;
		}
		if (entry) {
			break;
		}
	}
	if (shadowed && !routine.has_func_args) {
		const auto kind = kind_keyword();
		auto extra_info = Exception::InitializeExtraInfo("AMBIGUOUS_FUNCTION", optional_idx());
		extra_info["hint"] = absl::StrCat("Specify the argument list to select the ", kind, " unambiguously.");
		throw CatalogException(extra_info, absl::StrCat(kind, " name \"", routine_name, "\" is not unique"));
	}
	if (shadowed && !TakesParameterTypes(*entry, routine.func_parameters) &&
	    TakesParameterTypes(*shadowed, routine.func_parameters)) {
		entry = shadowed;
	}
	optional_ptr<MacroCatalogEntry> macro;
	if (entry && (entry->type == CatalogType::MACRO_ENTRY || entry->type == CatalogType::TABLE_MACRO_ENTRY)) {
		macro = entry->Cast<MacroCatalogEntry>();
	}
	optional_ptr<MacroFunction> overload;
	if (macro && !macro->internal && !every_overload) {
		if (routine.has_func_args) {
			auto found = absl::c_find_if(macro->macros, [&](const std::unique_ptr<MacroFunction> &candidate) {
				return candidate->HasParameterTypes(routine.func_parameters) &&
				       entry_retriever.ShowsOverload(*macro, *candidate);
			});
			if (found != macro->macros.end()) {
				overload = found->get();
			}
		} else if (macro->macros.size() > 1) {
			const auto kind = kind_keyword();
			auto extra_info = Exception::InitializeExtraInfo("AMBIGUOUS_FUNCTION", optional_idx());
			extra_info["hint"] = absl::StrCat("Specify the argument list to select the ", kind, " unambiguously.");
			throw CatalogException(extra_info, absl::StrCat(kind, " name \"", routine_name, "\" is not unique"));
		} else {
			overload = macro->macros[0].get();
		}
		if (!overload) {
			entry = nullptr;
		}
	}
	if (!entry) {
		if (if_not_found == OnEntryNotFound::RETURN_NULL) {
			return nullptr;
		}
		const auto noun = routine.include_functions ? "function" : "procedure";
		auto extra_info = Exception::InitializeExtraInfo("MISSING_ENTRY", optional_idx());
		extra_info["type"] = CatalogTypeToString(CatalogType::MACRO_ENTRY);
		throw CatalogException(extra_info,
		                       routine.has_func_args
		                           ? absl::StrCat(noun, " ", routine_name, "(",
		                                          MacroFunction::ParameterTypesToString(routine.func_parameters),
		                                          ") does not exist")
		                           : absl::StrCat("could not find a ", noun, " named \"", routine_name, "\""));
	}
	const bool procedure = overload ? overload->is_procedure : macro && macro->is_procedure;
	const bool kinds_differ = entry->ParentCatalog().Compatibility() == SqlCompatibility::POSTGRES;
	if (kinds_differ && (procedure ? !routine.include_procedures : !routine.include_functions)) {
		throw CatalogException(Exception::InitializeExtraInfo("WRONG_OBJECT_TYPE", optional_idx()),
		                       absl::StrCat(entry->name.GetIdentifierName(), "(",
		                                    MacroFunction::ParameterTypesToString(
		                                        overload ? overload->ParameterTypes() : routine.func_parameters),
		                                    ") is not a ", procedure ? "function" : "procedure"));
	}
	const StatementNaming naming {!routine.include_procedures  ? "function"
	                              : !routine.include_functions ? "procedure"
	                                                           : "routine",
	                              name.Path()};
	const auto statement_naming = named_by_statement ? &naming : nullptr;
	if (!macro) {
		Check(context, CheckAs(), *entry, use).Require(statement_naming);
		return entry;
	}
	if (overload) {
		routine.overload_oid = macro->OverloadOid(*overload);
	}
	for (auto &candidate : macro->macros) {
		if (!overload || candidate.get() == overload.get()) {
			Check(context, CheckAs(), macro->OverloadTarget(*candidate), use).Require(statement_naming);
		}
	}
	return entry;
}

} // namespace duckdb
