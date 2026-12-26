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

#include "iresearch/execution/physical_operator.hpp"

namespace duckdb {

//! PhysicalSecureView emits exactly the data it ingests - it only marks the
//! boundary of a secure view so that EXPLAIN and EXPLAIN ANALYZE can hide the
//! operators of the view and report their metrics as a single node.
class PhysicalSecureView : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::SECURE_VIEW;

 public:
  PhysicalSecureView(PhysicalPlan& physical_plan, PhysicalOperator& child,
                     std::string view_name,
                     std::vector<std::string> pushed_filters,
                     idx_t estimated_cardinality, bool hides_estimate);

  //! The name of the view - used for printing the plan
  std::string view_name;
  //! The filters that were pushed into the view - reported here because the
  //! operators inside are never shown
  std::vector<std::string> pushed_filters;
  bool hides_estimate;

 public:
  OperatorResultType Execute(ExecutionContext& context, DataChunk& input,
                             DataChunk& chunk, GlobalOperatorState& gstate,
                             OperatorState& state) const override;

  InsertionOrderPreservingMap<std::string> ParamsToString() const override;

  bool ParallelOperator() const override { return true; }
  PipelineExternalInputSupport GetExternalInputSupport() const override {
    return PipelineExternalInputSupport::SUPPORTED;
  }
};

}  // namespace duckdb
