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

#include "iresearch/types/expression_type.hpp"
#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/utils/meta/dispatch.hpp"

namespace duckdb {

using ValueComparisons = irs::TypeAxis<
  irs::TypeEntry<ExpressionType::COMPARE_EQUAL, Equals>,
  irs::TypeEntry<ExpressionType::COMPARE_NOTEQUAL, NotEquals>,
  irs::TypeEntry<ExpressionType::COMPARE_LESSTHAN, LessThan>,
  irs::TypeEntry<ExpressionType::COMPARE_GREATERTHAN, GreaterThan>,
  irs::TypeEntry<ExpressionType::COMPARE_LESSTHANOREQUALTO, LessThanEquals>,
  irs::TypeEntry<ExpressionType::COMPARE_GREATERTHANOREQUALTO,
                 GreaterThanEquals>>;

using Comparisons = ValueComparisons::With<
  irs::TypeEntry<ExpressionType::COMPARE_DISTINCT_FROM, DistinctFrom>,
  irs::TypeEntry<ExpressionType::COMPARE_NOT_DISTINCT_FROM, NotDistinctFrom>>;

}  // namespace duckdb
