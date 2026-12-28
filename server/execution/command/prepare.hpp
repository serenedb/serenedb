////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/types/string_type.hpp"
#include "server/execution/operator.hpp"
#include "server/execution/operator_type.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/session/prepared_statement_data.hpp"

namespace duckdb {

class PhysicalPrepare : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::PREPARE;

 public:
  PhysicalPrepare(PhysicalPlan& physical_plan, const Identifier& name_p,
                  std::shared_ptr<PreparedStatementData> prepared,
                  idx_t estimated_cardinality)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::PREPARE,
                       {LogicalType::BOOLEAN}, estimated_cardinality),
      name(physical_plan.ArenaRef().MakeString(name_p.GetIdentifierName())),
      prepared(std::move(prepared)) {}

  string_t name;
  std::shared_ptr<PreparedStatementData> prepared;

 public:
  // Source interface
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;

  bool IsSource() const override { return true; }
};

}  // namespace duckdb
