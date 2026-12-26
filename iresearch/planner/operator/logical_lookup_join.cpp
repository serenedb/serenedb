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

#include "iresearch/planner/operator/logical_lookup_join.hpp"

namespace duckdb {

LogicalLookupJoin::LogicalLookupJoin(
  std::unique_ptr<LogicalOperator> ids, std::unique_ptr<LogicalGet> source,
  std::vector<std::unique_ptr<Expression>> row_ids)
  : LogicalUnconditionalJoin(LogicalOperatorType::LOGICAL_LOOKUP_JOIN,
                             std::move(ids), std::move(source)) {
  expressions = std::move(row_ids);
  if (children[0]->has_estimated_cardinality) {
    SetEstimatedCardinality(children[0]->estimated_cardinality);
  }
}

idx_t LogicalLookupJoin::EstimateCardinality(ClientContext& context) {
  if (!has_estimated_cardinality) {
    SetEstimatedCardinality(children[0]->EstimateCardinality(context));
  }
  return estimated_cardinality;
}

}  // namespace duckdb
