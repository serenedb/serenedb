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
#include "iresearch/parser/parsed_data/sample_options.hpp"

namespace duckdb {

//! PhysicalStreamingSample represents a streaming sample using either system or
//! bernoulli sampling
class PhysicalStreamingSample : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::STREAMING_SAMPLE;

 public:
  PhysicalStreamingSample(PhysicalPlan& physical_plan,
                          std::vector<LogicalType> types,
                          std::unique_ptr<SampleOptions> options,
                          idx_t estimated_cardinality);

  std::unique_ptr<SampleOptions> sample_options;
  double percentage;
  double system_sample_phase;
  idx_t rows;

 public:
  // Operator interface
  std::unique_ptr<OperatorState> GetOperatorState(
    ExecutionContext& context) const override;
  OperatorResultType Execute(ExecutionContext& context, DataChunk& input,
                             DataChunk& chunk, GlobalOperatorState& gstate,
                             OperatorState& state) const override;

  bool ParallelOperator() const override;

  InsertionOrderPreservingMap<std::string> ParamsToString() const override;

 private:
  void SystemSamplePercent(DataChunk& input, DataChunk& result,
                           OperatorState& state) const;
  void SystemSampleRows(DataChunk& input, DataChunk& result,
                        OperatorState& state) const;
  void BernoulliSample(DataChunk& input, DataChunk& result,
                       OperatorState& state) const;
};

}  // namespace duckdb
