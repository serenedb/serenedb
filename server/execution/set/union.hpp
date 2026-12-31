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

#include <span>

#include "server/execution/operator.hpp"

namespace duckdb {

class PhysicalUnion : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::UNION;

 public:
  PhysicalUnion(
    PhysicalPlan& physical_plan, std::vector<LogicalType> types,
    std::span<const std::reference_wrapper<PhysicalOperator>> children_p,
    idx_t estimated_cardinality, bool allow_out_of_order);

  bool allow_out_of_order;

 public:
  void BuildPipelines(Pipeline& current, MetaPipeline& meta_pipeline) override;
  std::vector<std::reference_wrapper<const PhysicalOperator>> GetSources()
    const override;
};

}  // namespace duckdb
