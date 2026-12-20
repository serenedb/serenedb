//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/filter/table_filter_functions.cpp
//
//
//===----------------------------------------------------------------------===//

#include "iresearch/planner/filter/table_filter_functions.hpp"
#include "iresearch/planner/filter/table_filter_function_helpers.hpp"

#include "iresearch/common/exception/binder_exception.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

namespace duckdb {

// LCOV_EXCL_START
std::unique_ptr<FunctionData> TableFilterFunctions::Bind(BindScalarFunctionInput &input) {
	throw BinderException("Table filter functions are for internal use only!");
}

bool TableFilterFunctions::IsTableFilterFunction(const Identifier &name) {
	static const case_insensitive_set_view_t table_filter_functions {
	    BloomFilterScalarFun::NAME, DynamicFilterScalarFun::NAME, OptionalFilterScalarFun::NAME,
	    PrefixRangeScalarFun::NAME, SelectivityOptionalFilterScalarFun::NAME};
	return table_filter_functions.contains(name.GetIdentifierName());
}
// LCOV_EXCL_STOP

void GetThresholdAndVectorsToCheck(SelectivityOptionalFilterType type, float &selectivity_threshold,
                                   idx_t &n_vectors_to_check) {
	static constexpr float MIN_MAX_THRESHOLD = 0.9f;
	static constexpr float BF_THRESHOLD = 0.5f;
	static constexpr float PRF_THRESHOLD = 0.5f;
	static constexpr float IN_THRESHOLD = 0.5f;

	static constexpr idx_t MIN_MAX_CHECK_N = 6;
	static constexpr idx_t BF_CHECK_N = 6;
	static constexpr idx_t PRF_CHECK_N = 6;
	static constexpr idx_t IN_CHECK_N = 6;

	switch (type) {
	case SelectivityOptionalFilterType::MIN_MAX:
		selectivity_threshold = MIN_MAX_THRESHOLD;
		n_vectors_to_check = MIN_MAX_CHECK_N;
		return;
	case SelectivityOptionalFilterType::BF:
		selectivity_threshold = BF_THRESHOLD;
		n_vectors_to_check = BF_CHECK_N;
		return;
	case SelectivityOptionalFilterType::PRF:
		selectivity_threshold = PRF_THRESHOLD;
		n_vectors_to_check = PRF_CHECK_N;
		return;
	case SelectivityOptionalFilterType::IN_FILTER:
		selectivity_threshold = IN_THRESHOLD;
		n_vectors_to_check = IN_CHECK_N;
		return;
	default:
		throw NotImplementedException("GetThresholdAndVectorsToCheck");
	}
}

// The table filter functions are registered for (de)serialization only - TableFilterFunctions::Bind rejects
// ordinary binding - so they are constructed and specialized for the column type here rather than resolved
// through the catalog, and carry no catalog or schema name.
static std::unique_ptr<Expression> CreateSingleArgumentFunctionExpression(const ScalarFunction &function,
                                                                     const LogicalType &target_type,
                                                                     std::unique_ptr<FunctionData> bind_data) {
	std::vector<std::unique_ptr<Expression>> arguments;
	arguments.push_back(std::make_unique<BoundReferenceExpression>(target_type, storage_t(0)));
	return std::make_unique<BoundFunctionExpression>(BoundScalarFunction(function), std::move(arguments),
	                                          std::move(bind_data));
}

std::unique_ptr<Expression> CreateOptionalFilterExpression(std::unique_ptr<Expression> child_expr,
                                                      const LogicalType &target_type) {
	auto function = OptionalFilterScalarFun::GetFunction(target_type);
	auto bind_data = std::make_unique<OptionalFilterFunctionData>(std::move(child_expr));
	return CreateSingleArgumentFunctionExpression(function, target_type, std::move(bind_data));
}

std::unique_ptr<Expression> CreateSelectivityOptionalFilterExpression(std::unique_ptr<Expression> child_expr,
                                                                 const LogicalType &target_type,
                                                                 float selectivity_threshold,
                                                                 idx_t n_vectors_to_check) {
	auto function = SelectivityOptionalFilterScalarFun::GetFunction(target_type);
	function.SetErrorMode(child_expr && child_expr->CanThrow() ? FunctionErrors::CAN_THROW_RUNTIME_ERROR
	                                                           : FunctionErrors::CANNOT_ERROR);
	if (child_expr && child_expr->IsVolatile()) {
		function.SetVolatile();
	}
	auto bind_data = std::make_unique<SelectivityOptionalFilterFunctionData>(std::move(child_expr), selectivity_threshold,
	                                                                  n_vectors_to_check);
	return CreateSingleArgumentFunctionExpression(function, target_type, std::move(bind_data));
}

std::unique_ptr<Expression> CreateDynamicFilterExpression(std::shared_ptr<DynamicFilterData> filter_data,
                                                     const LogicalType &target_type) {
	return CreateDynamicFilterExpression(std::move(filter_data), target_type, nullptr);
}

std::unique_ptr<Expression> CreateDynamicFilterExpression(std::shared_ptr<DynamicFilterData> filter_data,
                                                     const LogicalType &target_type, std::unique_ptr<Expression> input) {
	auto function = DynamicFilterScalarFun::GetFunction(target_type);
	auto bind_data = std::make_unique<DynamicFilterFunctionData>(std::move(filter_data));
	if (!input) {
		input = std::make_unique<BoundReferenceExpression>(target_type, storage_t(0));
	} else {
		D_ASSERT(input->GetReturnType() == target_type);
	}
	std::vector<std::unique_ptr<Expression>> arguments;
	arguments.push_back(std::move(input));
	return std::make_unique<BoundFunctionExpression>(BoundScalarFunction(function), std::move(arguments),
	                                          std::move(bind_data));
}

std::string TableFilterFunctionToString(FunctionToStringInput &input) {
	// The single argument is the column reference; its ToString() is the column name.
	const std::string column_name = input.children.empty() ? std::string() : input.children[0]->ToString();
	return ExpressionFilter::InternalFunctionToString(input.bound_function.GetName().GetIdentifierName(),
	                                                  input.bind_data, column_name);
}

void TableFilterFunctionSerialize(Serializer &serializer, const optional_ptr<FunctionData> bind_data,
                                  const BoundScalarFunction &function) {
	// Runtime state cannot be serialized - write nothing
}

std::unique_ptr<FunctionData> TableFilterFunctionDeserialize(Deserializer &deserializer, BoundScalarFunction &function) {
	auto key_type = function.GetArguments().empty() ? LogicalType::ANY : function.GetArguments()[0];
	if (function.GetName() == BloomFilterScalarFun::NAME) {
		return std::make_unique<BloomFilterFunctionData>(std::shared_ptr<const BloomFilter>(), false, std::string(), key_type, 0.0f,
		                                          idx_t(0));
	}
	if (function.GetName() == PrefixRangeScalarFun::NAME) {
		return std::make_unique<PrefixRangeFunctionData>(nullptr, true, std::string(), key_type, 0.0f, idx_t(0));
	}
	if (function.GetName() == DynamicFilterScalarFun::NAME) {
		return std::make_unique<DynamicFilterFunctionData>(nullptr);
	}
	throw InternalException("Unsupported table filter function %s during deserialization", function.GetName());
}

} // namespace duckdb
