#include "iresearch/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/macro_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/pragma_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/window_function_catalog_entry.hpp"
#include "iresearch/function/scalar_macro_function.hpp"
#include "iresearch/function/table/catalog_listing.hpp"
#include "iresearch/function/table_macro_function.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <magic_enum/magic_enum.hpp>
#include <span>

namespace duckdb {
namespace {

struct ListedFunction {
	SchemaCatalogEntry &schema;
	FunctionEntry &entry;
	std::string_view type;
	const SimpleFunction *function;
	const MacroFunction *macro;
	std::optional<FunctionStability> stability;
};

bool ReturnsTable(const ListedFunction &row) {
	return !row.macro && !row.stability;
}

std::vector<LogicalType> ListDescribedTypes(const ListedFunction &row) {
	std::vector<LogicalType> types;
	if (row.macro) {
		types = row.macro->types;
		types.resize(row.macro->parameters.size(), LogicalType::UNKNOWN);
		return types;
	}
	auto &signature = row.function->GetSignature();
	if (ReturnsTable(row)) {
		for (idx_t i = 0; i < signature.GetPositionalParameterCount(); i++) {
			types.push_back(signature.GetParameter(i).GetType());
		}
		return types;
	}
	for (auto &type : ListedParameters(signature, &FunctionParameter::GetType)) {
		types.push_back(type);
	}
	return types;
}

optional_idx DescriptionSpecificity(const FunctionDescription &description, const std::vector<LogicalType> &types) {
	if (description.parameter_types.size() != types.size()) {
		return optional_idx::Invalid();
	}
	idx_t any_count = 0;
	for (idx_t i = 0; i < types.size(); i++) {
		if (description.parameter_types[i].id() == LogicalTypeId::ANY) {
			any_count++;
		} else if (description.parameter_types[i] != types[i]) {
			return optional_idx::Invalid();
		}
	}
	return any_count;
}

const FunctionDescription &FindDescription(const ListedFunction &row) {
	static const FunctionDescription NONE;
	auto &descriptions = row.entry.descriptions;
	if (descriptions.empty()) {
		return NONE;
	}
	const auto types = ListDescribedTypes(row);
	if (descriptions.size() == 1) {
		auto &described = descriptions[0].parameter_types;
		for (idx_t i = 0; i < std::min(described.size(), types.size()); i++) {
			if (described[i] != LogicalTypeId::ANY && described[i] != types[i]) {
				return NONE;
			}
		}
		return descriptions[0];
	}
	const FunctionDescription *best = &NONE;
	optional_idx best_specificity;
	for (auto &description : descriptions) {
		const auto specificity = DescriptionSpecificity(description, types);
		if (specificity.IsValid() &&
		    (!best_specificity.IsValid() || specificity.GetIndex() < best_specificity.GetIndex())) {
			best_specificity = specificity;
			best = &description;
		}
	}
	return *best;
}

std::span<const TypedKwarg> ListOptions(const ListedFunction &row) {
	auto options = ReturnsTable(row) ? row.function->GetSignature().GetTypedKwargs() : nullptr;
	return options ? options->GetOptions() : std::span<const TypedKwarg> {};
}

std::vector<std::string_view> ListParameterNames(const ListedFunction &row) {
	std::vector<std::string_view> names;
	if (row.macro) {
		for (auto &parameter : row.macro->parameters) {
			names.push_back(parameter->Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName());
		}
		return names;
	}
	for (auto &name : ListedParameters(row.function->GetSignature(), &FunctionParameter::GetName)) {
		names.push_back(name.GetIdentifierName());
	}
	for (auto &option : ListOptions(row)) {
		names.push_back(option.name.GetIdentifierName());
	}
	return names;
}

std::vector<std::optional<std::string>> ListParameterTypes(const ListedFunction &row) {
	std::vector<std::optional<std::string>> types;
	if (row.macro) {
		for (auto &type : row.macro->types) {
			types.push_back(type == LogicalType::UNKNOWN ? std::nullopt : std::optional {type.ToString()});
		}
		types.resize(row.macro->parameters.size());
		return types;
	}
	for (auto &type : ListedParameters(row.function->GetSignature(), &FunctionParameter::GetType)) {
		types.push_back(type.ToString());
	}
	for (auto &option : ListOptions(row)) {
		types.push_back(option.type.ToString());
	}
	return types;
}

std::optional<std::string> ListReturnType(const ListedFunction &row) {
	if (row.macro) {
		const bool declared = row.macro->type != MacroType::TABLE_MACRO && !row.macro->return_types.empty();
		return declared ? std::optional {row.macro->ResultType().ToString()} : std::nullopt;
	}
	return row.stability ? std::optional {row.function->GetReturnType().ToString()} : std::nullopt;
}

std::optional<std::string> ListFunctionVarargs(const ListedFunction &row) {
	if (row.macro || row.entry.type == CatalogType::WINDOW_FUNCTION_ENTRY) {
		return std::nullopt;
	}
	auto &signature = row.function->GetSignature();
	if (!ReturnsTable(row)) {
		return ListedVariadicType(signature);
	}
	auto args = signature.GetArgs();
	return args ? std::optional {args->GetType().ToString()} : std::nullopt;
}

std::optional<std::string> ListMacroDefinition(const ListedFunction &row) {
	if (!row.macro) {
		return std::nullopt;
	}
	return row.macro->type == MacroType::TABLE_MACRO ? row.macro->Cast<TableMacroFunction>().query_node->ToString()
	                                                 : row.macro->Cast<ScalarMacroFunction>().expression->ToString();
}

constexpr std::tuple FUNCTION_COLUMNS {
    Col {"database_name", listed::DATABASE_NAME},
    Col {"database_oid", [](auto &row) { return absl::StrCat(row.schema.catalog.GetOid()); }},
    Col {"schema_name", listed::SCHEMA_NAME},
    Col {"function_name", listed::NAME},
    Col {"alias_of",
         [](auto &row) {
	         auto &alias_of = row.entry.alias_of;
	         return alias_of == row.entry.name ? nullptr : NonEmptyText(alias_of.GetIdentifierName());
         }},
    Col {"function_type", &ListedFunction::type},
    Col {"description", [](auto &row) { return NonEmptyText(FindDescription(row).description); }},
    Col {"comment",
         [](auto &row) {
	         return TextOf(row.macro ? row.entry.template Cast<MacroCatalogEntry>().OverloadComment(*row.macro)
	                                 : row.entry.comment);
         }},
    Col {"tags", listed::TAGS},
    Col {"return_type", ListReturnType},
    Col {"parameters", ListParameterNames},
    Col {"parameter_types", ListParameterTypes},
    Col {"varargs", ListFunctionVarargs},
    Col {"macro_definition", ListMacroDefinition},
    Col {"has_side_effects",
         [](auto &row) {
	         return row.stability ? std::optional {*row.stability == FunctionStability::VOLATILE} : std::nullopt;
         }},
    Col {"internal", listed::INTERNAL},
    Col {"function_oid", listed::OID},
    Col {"examples", [](auto &row) -> auto & { return FindDescription(row).examples; }},
    Col {"stability",
         [](auto &row) {
	         return row.stability ? std::optional {magic_enum::enum_name(*row.stability)} : std::nullopt;
         }},
    Col {"categories", [](auto &row) -> auto & { return FindDescription(row).categories; }},
};

void AddOverloads(SchemaCatalogEntry &schema, FunctionEntry &entry, std::vector<ListedFunction> &rows) {
	const auto add = [&](std::string_view type, auto &functions, auto stability) {
		for (auto &function : functions.functions) {
			rows.emplace_back(schema, entry, type, function.get(), nullptr, stability(*function));
		}
	};
	const auto declared = [](auto &function) { return function.GetStability(); };
	const auto consistent = [](auto &) { return FunctionStability::CONSISTENT; };
	const auto none = [](auto &) { return std::nullopt; };
	switch (entry.type) {
	case CatalogType::SCALAR_FUNCTION_ENTRY:
		return add("scalar", entry.Cast<ScalarFunctionCatalogEntry>().functions, declared);
	case CatalogType::AGGREGATE_FUNCTION_ENTRY:
		return add("aggregate", entry.Cast<AggregateFunctionCatalogEntry>().functions, declared);
	case CatalogType::WINDOW_FUNCTION_ENTRY:
		return add("window", entry.Cast<WindowFunctionCatalogEntry>().functions, consistent);
	case CatalogType::TABLE_FUNCTION_ENTRY:
		return add("table", entry.Cast<TableFunctionCatalogEntry>().functions, none);
	case CatalogType::PRAGMA_FUNCTION_ENTRY:
		return add("pragma", entry.Cast<PragmaFunctionCatalogEntry>().functions, none);
	case CatalogType::MACRO_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY:
		for (auto &macro : entry.Cast<MacroCatalogEntry>().macros) {
			rows.emplace_back(schema, entry, macro->type == MacroType::TABLE_MACRO ? "table_macro" : "macro", nullptr,
			                  macro.get(), std::nullopt);
		}
		return;
	default:
		throw InternalException("FIXME: unrecognized function type in sdb_functions");
	}
}

ListedRows<ListedFunction> ListFunctions(ClientContext &context, TableFunctionInitInput &input) {
	struct Function {
		SchemaCatalogEntry *schema;
		FunctionEntry *entry;
	};
	std::vector<Function> functions;
	const auto types = {CatalogType::SCALAR_FUNCTION_ENTRY, CatalogType::TABLE_FUNCTION_ENTRY,
	                    CatalogType::PRAGMA_FUNCTION_ENTRY};
	const CatalogEntryRetriever retriever(NoCheck, context);
	for (SchemaCatalogEntry &schema : ListedSchemas(context, input, types)) {
		for (auto type : types) {
			Catalog::ScanListedEntries(retriever, schema, type, [&](CatalogEntry &entry) {
				functions.emplace_back(&schema, &entry.Cast<FunctionEntry>());
			});
		}
	}
	absl::c_sort(functions, [](auto &x, auto &y) { return x.entry->type < y.entry->type; });
	std::vector<ListedFunction> rows;
	for (auto &function : functions) {
		AddOverloads(*function.schema, *function.entry, rows);
	}
	return rows;
}

} // namespace

void DuckDBFunctionsFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(CatalogListing<FUNCTION_COLUMNS, ListFunctions>("sdb_functions"));
}

} // namespace duckdb
