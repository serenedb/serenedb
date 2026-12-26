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

#include "iresearch/planner/operator/logical_sample.hpp"

namespace duckdb {

LogicalSample::LogicalSample()
  : LogicalOperator(LogicalOperatorType::LOGICAL_SAMPLE) {}

LogicalSample::LogicalSample(std::unique_ptr<SampleOptions> sample_options_p,
                             std::unique_ptr<LogicalOperator> child)
  : LogicalOperator(LogicalOperatorType::LOGICAL_SAMPLE),
    sample_options(std::move(sample_options_p)) {
  children.push_back(std::move(child));
}

std::vector<ColumnBinding> LogicalSample::GetColumnBindings() {
  return GetDerivedColumnBindings();
}

idx_t LogicalSample::EstimateCardinality(ClientContext& context) {
  auto child_cardinality = children[0]->EstimateCardinality(context);
  if (sample_options->is_percentage) {
    double sample_cardinality =
      double(child_cardinality) *
      (sample_options->sample_size.GetValue<double>() / 100.0);
    if (sample_cardinality > double(child_cardinality)) {
      return child_cardinality;
    }
    return idx_t(sample_cardinality);
  } else {
    auto sample_size = sample_options->sample_size.GetValue<uint64_t>();
    if (sample_size < child_cardinality) {
      return sample_size;
    }
  }
  return child_cardinality;
}

void LogicalSample::ResolveTypes() { types = children[0]->types; }

}  // namespace duckdb
