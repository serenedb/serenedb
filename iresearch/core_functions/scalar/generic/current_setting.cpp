#include "iresearch/core_functions/scalar/generic_functions.hpp"

#include "iresearch/catalog/permissions.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_search_path.hpp"
#include "iresearch/common/exception/parser_exception.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/vector/vector_iterator.hpp"
#include "iresearch/common/vector/vector_writer.hpp"

namespace duckdb {

namespace {
struct CurrentSettingBindData : public FunctionData {
	explicit CurrentSettingBindData(Value value_p) : value(std::move(value_p)) {
	}

	Value value;

public:
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<CurrentSettingBindData>(value);
	}

	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<CurrentSettingBindData>();
		return Value::NotDistinctFrom(value, other.value);
	}
};

struct FunctionSettingsBindData : public FunctionData {
	explicit FunctionSettingsBindData(shared_ptr<CatalogSearchPath> search_path_p)
	    : search_path(std::move(search_path_p)) {
	}

	shared_ptr<CatalogSearchPath> search_path;

public:
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<FunctionSettingsBindData>(search_path);
	}

	bool Equals(const FunctionData &other_p) const override {
		auto &other = other_p.Cast<FunctionSettingsBindData>();
		return search_path == other.search_path;
	}
};

bool FunctionSetting(const shared_ptr<CatalogSearchPath> &search_path, const Identifier &key, Value &value) {
	if (!search_path || !StringUtil::CIEquals(key.GetIdentifierName(), "search_path")) {
		return false;
	}
	value = Value(search_path->SettingValue());
	return true;
}

void CurrentSettingFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<CurrentSettingBindData>();
	result.Reference(info.value, count_t(args.size()));
}

void CurrentSettingDynamic(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &context = state.GetContext();
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<FunctionSettingsBindData>();
	auto &role = Role(state);
	auto &function_path = info.search_path;
	auto names = args.data[0].Values<string_t>();
	auto writer = FlatVector::Writer<string_t>(result, args.size());
	for (auto entry : names) {
		if (!entry.IsValid()) {
			writer.WriteNull();
			continue;
		}
		Identifier key(entry.GetValue().GetString());
		Value val;
		if (!FunctionSetting(function_path, key, val) && !context.TryGetCurrentSetting(role, key, val)) {
			Catalog::AutoloadExtensionByConfigName(context, key);
			if (!context.TryGetCurrentSetting(role, key, val)) {
				throw InvalidInputException("unrecognized configuration parameter %s", key);
			}
		}
		val = Settings::FormatDisplayValue(context, val);
		if (val.IsNull()) {
			writer.WriteNull();
			continue;
		}
		auto text = val.ToString();
		writer.WriteValue(string_t(text));
	}
}

unique_ptr<FunctionData> CurrentSettingBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &bound_function = input.GetBoundFunction();
	auto &key_child = input.GetArguments()[0];
	auto function_path = input.HasBinder() ? input.GetBinder().EntryRetriever().FunctionSearchPath() : nullptr;
	if (!key_child->HasParameter() && !key_child->IsFoldable()) {
		bound_function.SetFunctionCallback(CurrentSettingDynamic);
		bound_function.SetReturnType(LogicalType::VARCHAR);
		return make_uniq<FunctionSettingsBindData>(std::move(function_path));
	}

	auto key_val = input.GetNonNullConstant(0);
	auto key = key_val.GetValue<Identifier>();
	if (key.empty()) {
		throw ParserException("Key name for current_setting must not be empty");
	}
	Value val;
	if (!FunctionSetting(function_path, key, val) && !context.TryGetCurrentSetting(input.Role(), key, val)) {
		auto extension_name = Catalog::AutoloadExtensionByConfigName(context, key);
		// If autoloader didn't throw, the config is now available
		context.TryGetCurrentSetting(input.Role(), key, val);
	}

	val = Settings::FormatDisplayValue(context, val);
	bound_function.SetReturnType(val.type());
	return make_uniq<CurrentSettingBindData>(val);
}

} // namespace

ScalarFunction CurrentSettingFun::GetFunction() {
	auto fun = ScalarFunction({}, LogicalType::ANY, CurrentSettingFunction, CurrentSettingBind);
	fun.GetSignature().AddParameter("setting_name", LogicalType::VARCHAR);
	fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	// the value of the setting can change between queries
	fun.SetStability(FunctionStability::CONSISTENT_WITHIN_QUERY);
	return fun;
}

} // namespace duckdb
