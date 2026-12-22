////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/function/scalar/sort_key_functions.hpp"

#include "iresearch/common/sorting/sort_key.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/scalar/generic_functions.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"

namespace duckdb {

namespace {

struct SortKeyBindData final : public FunctionData {
	explicit SortKeyBindData(std::vector<OrderModifiers> modifiers) : modifiers(std::move(modifiers)) {
	}

	bool Equals(const FunctionData &other) const final {
		return modifiers == other.Cast<SortKeyBindData>().modifiers;
	}
	std::unique_ptr<FunctionData> Copy() const final {
		return std::make_unique<SortKeyBindData>(modifiers);
	}

	std::vector<OrderModifiers> modifiers;
};

LogicalType SortKeyResultType(const std::vector<LogicalType> &types) {
	return SortKeyUtils::GetWidth(types) <= sizeof(int64_t) ? LogicalType::BIGINT : LogicalType::BLOB;
}

std::unique_ptr<FunctionData> CreateSortKeyBind(BindScalarFunctionInput &input) {
	auto &arguments = input.GetArguments();
	if (arguments.size() % 2 != 0) {
		throw BinderException(
		    "Arguments to create_sort_key must be [key1, sort_specifier1, key2, sort_specifier2, ...]");
	}
	std::vector<LogicalType> types;
	std::vector<OrderModifiers> modifiers;
	types.reserve(arguments.size() / 2);
	modifiers.reserve(arguments.size() / 2);
	for (idx_t i = 0; i < arguments.size(); i += 2) {
		types.push_back(arguments[i]->GetReturnType());
		modifiers.push_back(OrderModifiers::Parse(input.GetNonNullConstant(i + 1).ToString()));
	}
	input.GetBoundFunction().SetReturnType(SortKeyResultType(types));
	return std::make_unique<SortKeyBindData>(std::move(modifiers));
}

void CreateSortKeyFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	const auto &bind_data = state.expr.Cast<BoundFunctionExpression>().BindInfo()->Cast<SortKeyBindData>();
	CreateSortKeyHelpers::CreateSortKey(args, bind_data.modifiers, result, 2);
}

void DecodeSortKeyFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	const auto &bind_data = state.expr.Cast<BoundFunctionExpression>().BindInfo()->Cast<SortKeyBindData>();
	CreateSortKeyHelpers::DecodeSortKeys(args.data[0], args.size(), bind_data.modifiers,
	                                     StructVector::GetEntries(result));
}

} // namespace

ScalarFunction CreateSortKeyFun::GetFunction() {
	ScalarFunction sort_key_function("create_sort_key", {LogicalType::ANY}, LogicalType::BLOB, CreateSortKeyFunction,
	                                 CreateSortKeyBind);
	sort_key_function.GetSignature().GetParameter(0).SetName("key1");
	sort_key_function.GetSignature().AddArgs("args", LogicalType::ANY);
	sort_key_function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	return sort_key_function;
}

std::unique_ptr<Expression> BindDecodeSortKey(std::unique_ptr<Expression> sort_key, child_list_t<LogicalType> columns,
                                              std::vector<OrderModifiers> modifiers) {
	D_ASSERT(columns.size() == modifiers.size());
	ScalarFunction definition("decode_sort_key", {sort_key->GetReturnType()}, LogicalType::STRUCT(std::move(columns)),
	                          DecodeSortKeyFunction);
	std::vector<std::unique_ptr<Expression>> children;
	children.push_back(std::move(sort_key));
	return std::make_unique<BoundFunctionExpression>(BoundScalarFunction(definition), std::move(children),
	                                                 std::make_unique<SortKeyBindData>(std::move(modifiers)));
}

} // namespace duckdb
