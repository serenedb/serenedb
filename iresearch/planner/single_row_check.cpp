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

#include "iresearch/planner/single_row_check.hpp"

#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/scalar/generic_functions.hpp"
#include "iresearch/planner/expression/bound_case_expression.hpp"
#include "iresearch/planner/expression/bound_comparison_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"

namespace duckdb {

std::unique_ptr<Expression> CheckSingleRow(ClientContext &context, std::unique_ptr<Expression> row_count,
                                           std::unique_ptr<Expression> value) {
	auto several_rows = BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHAN, std::move(row_count),
	                                                      std::make_unique<BoundConstantExpression>(Value::BIGINT(1)));
	std::vector<std::unique_ptr<Expression>> message;
	message.push_back(std::make_unique<BoundConstantExpression>(
	    Value("More than one row returned by a subquery used as an expression - scalar subqueries can only "
	          "return a single row.")));
	auto error = BindBuiltinScalarFunction(context, ErrorFun::Name, std::move(message));
	error->SetReturnType(value->GetReturnType());
	return std::make_unique<BoundCaseExpression>(std::move(several_rows), std::move(error), std::move(value));
}

} // namespace duckdb
