#include "iresearch/function/function_set.hpp"
#include "iresearch/function/function_binder.hpp"

#include <absl/strings/str_join.h>

namespace duckdb {

ScalarFunctionSet::ScalarFunctionSet() : FunctionSet("") {
}

ScalarFunctionSet::ScalarFunctionSet(Identifier name) : FunctionSet(std::move(name)) {
}

ScalarFunctionSet::ScalarFunctionSet(ScalarFunction fun) : FunctionSet(fun.name) {
	AddFunction(std::move(fun));
}

std::shared_ptr<const ScalarFunction> ScalarFunctionSet::GetFunctionByArguments(ClientContext &context,
                                                                           const std::vector<LogicalType> &arguments) {
	ErrorData error;
	FunctionBinder binder(context);
	auto index = binder.BindFunction(name, *this, arguments, error);
	if (!index.IsValid()) {
		error.Throw(absl::StrCat("Failed to find function ", SQLQuotedIdentifier::ToString(name), "(",
		                         absl::StrJoin(arguments, ",", ToStringFormatter()), ")\n"));
	}
	return GetFunctionByOffset(index.GetIndex());
}

AggregateFunctionSet::AggregateFunctionSet() : FunctionSet("") {
}

AggregateFunctionSet::AggregateFunctionSet(Identifier name) : FunctionSet(std::move(name)) {
}

std::shared_ptr<const AggregateFunction> AggregateFunctionSet::GetFunctionByArguments(ClientContext &context,
                                                                                 const std::vector<LogicalType> &arguments) {
	ErrorData error;
	FunctionBinder binder(context);
	auto index = binder.BindFunction(name, *this, arguments, error);
	if (!index.IsValid()) {
		error.Throw(absl::StrCat("Failed to find function ", SQLQuotedIdentifier::ToString(name), "(",
		                         absl::StrJoin(arguments, ",", ToStringFormatter()), ")\n"));
	}
	return GetFunctionByOffset(index.GetIndex());
}

WindowFunctionSet::WindowFunctionSet() : FunctionSet("") {
}

std::shared_ptr<const WindowFunction> WindowFunctionSet::GetFunctionByArguments(ClientContext &context,
                                                                           const std::vector<LogicalType> &arguments) {
	ErrorData error;
	FunctionBinder binder(context);
	auto index = binder.BindFunction(name, *this, arguments, error);
	if (!index.IsValid()) {
		error.Throw(absl::StrCat("Failed to find function ", SQLQuotedIdentifier::ToString(name), "(",
		                         absl::StrJoin(arguments, ",", ToStringFormatter()), ")\n"));
	}
	return GetFunctionByOffset(index.GetIndex());
}

TableFunctionSet::TableFunctionSet(Identifier name) : FunctionSet(std::move(name)) {
}

TableFunctionSet::TableFunctionSet(TableFunction fun) : FunctionSet(fun.name) {
	AddFunction(std::move(fun));
}

std::shared_ptr<const TableFunction> TableFunctionSet::GetFunctionByArguments(ClientContext &context,
                                                                         const std::vector<LogicalType> &arguments) {
	ErrorData error;
	FunctionBinder binder(context);
	auto index = binder.BindFunction(name, *this, arguments, error);
	if (!index.IsValid()) {
		error.Throw(absl::StrCat("Failed to find function ", SQLQuotedIdentifier::ToString(name), "(",
		                         absl::StrJoin(arguments, ",", ToStringFormatter()), ")\n"));
	}
	return GetFunctionByOffset(index.GetIndex());
}

PragmaFunctionSet::PragmaFunctionSet(Identifier name) : FunctionSet(std::move(name)) {
}

PragmaFunctionSet::PragmaFunctionSet(PragmaFunction fun) : FunctionSet(fun.name) {
	AddFunction(std::move(fun));
}

} // namespace duckdb
