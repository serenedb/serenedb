#include "iresearch/common/vector/map_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/function/table/system_functions.hpp"
#include "iresearch/parser/parsed_data/create_scalar_function_info.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/logging/log_manager.hpp"
#include "iresearch/logging/log_type.hpp"
#include "iresearch/function/cast/vector_cast_helpers.hpp"
#include "iresearch/common/types/data_chunk.hpp"

#include <absl/strings/str_cat.h>

#include "utf8proc.hpp"

namespace duckdb {

namespace {

struct ParseLogMessageData : FunctionData {
	explicit ParseLogMessageData(const LogType &log_type_p) : log_type(log_type_p) {
	}
	const LogType &log_type;

	std::unique_ptr<FunctionData> Copy() const override {
		return std::make_unique<ParseLogMessageData>(log_type);
	}
	bool Equals(const FunctionData &other_p) const override {
		return log_type.name == other_p.Cast<ParseLogMessageData>().log_type.name;
	}
};

std::unique_ptr<FunctionData> ParseLogMessageBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &bound_function = input.GetBoundFunction();
	auto &arguments = input.GetArguments();

	if (arguments.size() != 2) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION), ERR_MSG("structured_log_schema: expects 1 argument"));
	}

	auto type_val = input.GetConstant(0);

	if (arguments[0]->GetReturnType().id() != LogicalTypeId::VARCHAR) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
		                ERR_MSG("structured_log_schema: 'log_type' argument must be a string"));
	}

	auto type = StringValue::Get(type_val);

	auto lookup = LogManager::Get(context).LookupLogType(type);

	if (!lookup) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_OBJECT), ERR_MSG("structured_log_schema: '", type, "' not found"));
	}

	if (!lookup->is_structured) {
		// Unstructured types we simply wrap in a struct with a single field called message
		child_list_t<LogicalType> children = {{"message", LogicalType::VARCHAR}};
		bound_function.SetReturnType(LogicalType::STRUCT(children));
	} else {
		D_ASSERT(lookup->type.IsNested());
		bound_function.SetReturnType(lookup->type);
	}

	return std::make_unique<ParseLogMessageData>(*lookup);
}

void ParseLogMessageFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	const auto &info = func_expr.BindInfo()->Cast<ParseLogMessageData>();

	if (info.log_type.is_structured) {
		// TODO: allow more complex parsing operations than DefaultCast
		VectorOperations::DefaultCast(args.data[1], result, args.size(), true);
	} else {
		auto &struct_entries = StructVector::GetEntries(result);
		struct_entries[0].Reference(args.data[1]);
	}
}

} // namespace

void ParseLogMessageFun::RegisterFunction(BuiltinFunctions &set) {
	auto name = absl::StrCat("parse_", set.SystemObjectName("log_message").GetIdentifierName());
	auto fun = ScalarFunction({}, LogicalType::ANY, ParseLogMessageFunction, ParseLogMessageBind, nullptr, nullptr,
	                          LogicalType(LogicalTypeId::INVALID));
	fun.name = Identifier(name);
	fun.GetSignature().AddParameter("type", LogicalType::VARCHAR).AddParameter("message", LogicalType::VARCHAR);
	fun.SetErrorMode(FunctionErrors::CAN_THROW_RUNTIME_ERROR);

	FunctionDescription description;
	description.parameter_names = {"type", "message"};
	description.parameter_types = {LogicalType::ANY, LogicalType::ANY};
	description.description = "Parse the message into the expected logical type";
	description.examples = {absl::StrCat(name, "('FileSystem', log_message)")};
	CreateScalarFunctionInfo info(std::move(fun));
	info.descriptions.push_back(std::move(description));
	set.AddFunction(std::move(info));
}

} // namespace duckdb
