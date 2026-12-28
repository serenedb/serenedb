////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_unconditional_join.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

class LogicalLookupJoin : public LogicalUnconditionalJoin {
  LogicalLookupJoin()
    : LogicalUnconditionalJoin(LogicalOperatorType::LOGICAL_LOOKUP_JOIN) {}

 public:
  static constexpr const LogicalOperatorType TYPE =
    LogicalOperatorType::LOGICAL_LOOKUP_JOIN;

 public:
  LogicalLookupJoin(std::unique_ptr<LogicalOperator> ids,
                    std::unique_ptr<LogicalGet> source,
                    std::vector<std::unique_ptr<Expression>> row_ids);

 public:
  LogicalGet& GetSource() { return downCast<LogicalGet>(*children[1]); }

  idx_t EstimateCardinality(ClientContext& context) override;

  void Serialize(Serializer& serializer) const override;
  std::unique_ptr<LogicalOperator> Copy() const final;
};

}  // namespace duckdb
