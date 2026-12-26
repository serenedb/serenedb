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

#pragma once

#include <memory>

#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/function/scalar_function.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"

namespace duckdb {

std::unique_ptr<BucketRewrite> ICUDateTruncBucketRewrite(
  ClientContext& context, const BoundFunctionExpression& expr);
std::unique_ptr<BucketRewrite> ICUTimeBucketBucketRewrite(
  ClientContext& context, const BoundFunctionExpression& expr);
std::unique_ptr<BucketRewrite> ICUDateCastBucketRewrite(
  ClientContext& context, const BoundFunctionExpression& cast);
std::unique_ptr<BucketRewrite> ICUStrfTimeBucketRewrite(
  ClientContext& context, const BoundFunctionExpression& expr);
std::unique_ptr<BucketRewrite> ICUMonthNameBucketRewrite(
  ClientContext& context, const BoundFunctionExpression& expr);
std::unique_ptr<BucketRewrite> ICUDayNameBucketRewrite(
  ClientContext& context, const BoundFunctionExpression& expr);
std::unique_ptr<BucketRewrite> ICULastDayBucketRewrite(
  ClientContext& context, const BoundFunctionExpression& expr);

void RegisterICUBucketFunctions(BuiltinFunctions& loader);

}  // namespace duckdb
