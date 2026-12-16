#include "iresearch/catalog/catalog_entry/scalar_function_catalog_entry.hpp"

#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/common/vector.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/parser/parsed_data/alter_scalar_function_info.hpp"
#include "iresearch/catalog/catalog.hpp"

namespace duckdb {

constexpr const char *ScalarFunctionCatalogEntry::Name;

ScalarFunctionCatalogEntry::ScalarFunctionCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema,
                                                       CreateScalarFunctionInfo &info)
    : FunctionEntry(CatalogType::SCALAR_FUNCTION_ENTRY, catalog, schema, info), functions(info.functions) {
	for (auto &function : functions.functions) {
		function = FinalizeFunction(*function);
	}
}

shared_ptr<const ScalarFunction> ScalarFunctionCatalogEntry::FinalizeFunction(ScalarFunction function) const {
	auto result = make_shared_ptr<ScalarFunction>(std::move(function));
	result->SetQualifiedName(GetQualifiedName(name));
	return result;
}

unique_ptr<CatalogEntry> ScalarFunctionCatalogEntry::AlterEntry(CatalogTransaction transaction, AlterInfo &info) {
	if (info.type != AlterType::ALTER_SCALAR_FUNCTION) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
		                ERR_MSG("Attempting to alter ScalarFunctionCatalogEntry with unsupported alter type"));
	}
	auto &function_info = info.Cast<AlterScalarFunctionInfo>();
	if (function_info.alter_scalar_function_type != AlterScalarFunctionType::ADD_FUNCTION_OVERLOADS) {
		THROW_SQL_ERROR(
		    ERR_CODE(ERRCODE_INTERNAL_ERROR),
		    ERR_MSG("Attempting to alter ScalarFunctionCatalogEntry with unsupported alter scalar function type"));
	}
	auto &add_overloads = function_info.Cast<AddScalarFunctionOverloadInfo>();

	ScalarFunctionSet new_set = functions;
	if (!new_set.MergeFunctionSet(add_overloads.new_overloads->functions, true)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_DUPLICATE_FUNCTION),
		                ERR_MSG("Failed to add new function overloads to function ", SQLQuotedIdentifier::ToString(name),
		                        ": function overload already exists"));
	}
	CreateScalarFunctionInfo new_info(std::move(new_set));
	new_info.internal = internal;
	new_info.descriptions = descriptions;
	new_info.descriptions.insert(new_info.descriptions.end(), add_overloads.new_overloads->descriptions.begin(),
	                             add_overloads.new_overloads->descriptions.end());
	return make_uniq<ScalarFunctionCatalogEntry>(catalog, ParentSchema(transaction), new_info);
}

} // namespace duckdb
