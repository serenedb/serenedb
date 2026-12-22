#include "server/planner/binder.hpp"
#include "server/parser/statement/pragma.hpp"
#include "server/planner/operator/pragma.hpp"
#include "server/catalog/entry/pragma_function.hpp"
#include "server/catalog/entry/table_function.hpp"
#include "server/catalog/catalog.hpp"
#include "server/function/binder.hpp"
#include "server/planner/expression_binder/constant.hpp"
#include "server/execution/expression/executor.hpp"

namespace duckdb {

std::unique_ptr<BoundPragmaInfo> Binder::BindPragma(PragmaInfo &info, QueryLocation error_location) {
	// the arguments are bound here and folded to constants only after the overload has been chosen, so that a
	// literal keeps its literal type for overload selection - as for every other function kind
	std::vector<std::unique_ptr<Expression>> positional_arguments;
	std::vector<std::pair<Identifier, std::unique_ptr<Expression>>> named_arguments;

	ConstantBinder pragma_binder(*this, context, "PRAGMA value");
	for (auto &param : info.parameters) {
		positional_arguments.push_back(pragma_binder.Bind(param));
	}
	for (auto &entry : info.named_parameters) {
		named_arguments.emplace_back(Identifier(entry.first), pragma_binder.Bind(entry.second));
	}

	// bind the pragma function
	auto entry = Catalog::GetBuiltinEntry<PragmaFunctionCatalogEntry>(context, info.name, OnEntryNotFound::RETURN_NULL);
	if (!entry) {
		// try to find whether a table entry might exist
		auto table_entry =
		    Catalog::GetBuiltinEntry<TableFunctionCatalogEntry>(context, info.name, OnEntryNotFound::RETURN_NULL);
		if (table_entry) {
			// there is a table entry with the same name, now throw more explicit error message
			throw CatalogException("Pragma Function with name %s does not exist, but a table function with the same "
			                       "name exists, try `CALL %s(...)`",
			                       info.name, info.name);
		}
		// rebind to throw exception
		entry =
		    Catalog::GetBuiltinEntry<PragmaFunctionCatalogEntry>(context, info.name, OnEntryNotFound::THROW_EXCEPTION);
	}
	Execute(*entry);

	FunctionBinder function_binder(*this);
	ErrorData error;
	// selection, folding, casting and named-argument checking all happen in the function binder
	std::vector<Value> params;
	named_argument_map_t named_parameters;
	auto bound_idx = function_binder.BindFunction(entry->name, entry->functions, positional_arguments, named_arguments,
	                                              params, named_parameters, error);
	if (!bound_idx.IsValid()) {
		D_ASSERT(error.HasError());
		error.AddQueryLocation(error_location);
		error.Throw();
	}
	auto bound_function = *entry->functions.GetFunctionByOffset(bound_idx.GetIndex());
	return std::make_unique<BoundPragmaInfo>(std::move(bound_function), std::move(params), std::move(named_parameters));
}

BoundStatement Binder::Bind(PragmaStatement &stmt) {
	// bind the pragma function
	auto bound_info = BindPragma(*stmt.info, stmt.stmt_location);
	if (!bound_info->function.function) {
		throw BinderException("PRAGMA function does not have a function specified");
	}

	BoundStatement result;
	result.names = {"Success"};
	result.types = {LogicalType::BOOLEAN};
	result.plan = std::make_unique<LogicalPragma>(std::move(bound_info));

	auto &properties = GetStatementProperties();
	properties.return_type = StatementReturnType::QUERY_RESULT;
	return result;
}

} // namespace duckdb
