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

#include <iresearch/planner/expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>

#include "comparison_op.hpp"
#include "search_filter_builder.hpp"

namespace sdb::connector {

struct FilterContext;  // ts_common.hpp

const duckdb::Expression& PeelSameTypeIdCast(const duckdb::Expression& expr);

// Returns the inner expression as a ST_Distance_Centroid(field, centroid)
// call when it matches that exact shape, or nullptr otherwise.
const duckdb::BoundFunctionExpression* TryGetGeoDistanceCall(
  const duckdb::Expression& expr);

// ST_Distance_Centroid(field, centroid) = / != distance  ->  point range.
void FromGeoDistanceBinaryEq(BoolTarget filter, const FilterContext& ctx,
                             const duckdb::BoundFunctionExpression& geo_call,
                             const duckdb::Expression& dist_expr);

// ST_Distance_Centroid(field, centroid) </<=/>/>= distance  ->  one-sided.
void FromGeoDistanceComparison(BoolTarget filter, const FilterContext& ctx,
                               const duckdb::BoundFunctionExpression& geo_call,
                               const duckdb::Expression& dist_expr,
                               ComparisonOp op);

// Dispatch a function expression that names a geo predicate
// (ST_Distance_Between / ST_Intersects / ST_Contains). Returns false
// if `func` is not a geo function so the caller can fall through; a geo
// function that fails to build throws.
bool TryDispatchGeoFunction(BoolTarget filter, const FilterContext& ctx,
                            const duckdb::BoundFunctionExpression& func);

}  // namespace sdb::connector
