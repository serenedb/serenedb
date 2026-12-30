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

#include "server/execution/sample/streaming_sample.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>

#include <array>
#include <magic_enum/magic_enum.hpp>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/math/random_engine.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/plan/generator.hpp"
#include "server/execution/scan/state.hpp"

namespace duckdb {

PhysicalStreamingSample::PhysicalStreamingSample(
  PhysicalPlan& physical_plan, std::vector<LogicalType> types,
  std::unique_ptr<SampleOptions> options, idx_t estimated_cardinality)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::STREAMING_SAMPLE,
                     std::move(types), estimated_cardinality),
    sample_options(std::move(options)) {
  physical_plan.AddSample(*sample_options);
}

//===--------------------------------------------------------------------===//
// Operator
//===--------------------------------------------------------------------===//
class StreamingSampleOperatorState : public OperatorState {
 public:
  StreamingSampleOperatorState(const ScanSamplingInfo& sampling, int64_t seed)
    : sampling(sampling), random(seed) {}

  const ScanSamplingInfo sampling;
  RandomEngine random;
  idx_t rows_seen = 0;

  bool takes_vector = false;
  idx_t left_in_vector = 0;
};

void PhysicalStreamingSample::SystemSamplePercent(
  DataChunk& input, DataChunk& result, OperatorState& state_p) const {
  // system sampling: we throw one dice per vector
  auto& state = downCast<StreamingSampleOperatorState>(state_p);
  if (!sample_options->repeatable) {
    if (state.sampling.KeepsVector(state.random)) {
      result.Reference(input);
    }
    return;
  }
  idx_t result_count = 0;
  SelectionVector sel;
  for (idx_t begin = 0; begin < input.size();) {
    if (state.left_in_vector == 0) {
      state.takes_vector = state.sampling.KeepsVector(state.random);
      state.left_in_vector = STANDARD_VECTOR_SIZE;
    }
    const auto count = std::min(state.left_in_vector, input.size() - begin);
    state.left_in_vector -= count;
    if (state.takes_vector) {
      if (count == input.size()) {
        result.Reference(input);
        return;
      }
      if (!sel.IsSet()) {
        sel.Initialize(input.size());
      }
      for (idx_t row = begin; row < begin + count; row++) {
        sel.set_index(result_count++, row);
      }
    }
    begin += count;
  }
  if (result_count == input.size()) {
    result.Reference(input);
  } else if (result_count > 0) {
    result.Slice(input, sel, result_count);
  }
}

void PhysicalStreamingSample::SystemSampleRows(DataChunk& input,
                                               DataChunk& result,
                                               OperatorState& state_p) const {
  auto& state = downCast<StreamingSampleOperatorState>(state_p);
  if (state.sampling.sample_rate >= 1) {
    result.Reference(input);
    return;
  }
  SelectionVector sel(input.size());
  const auto selected =
    state.sampling.SelectRows(state.rows_seen, input.size(), sel);
  state.rows_seen += input.size();
  if (selected > 0) {
    result.Slice(input, sel, selected);
  }
}

void PhysicalStreamingSample::BernoulliSample(DataChunk& input,
                                              DataChunk& result,
                                              OperatorState& state_p) const {
  // bernoulli sampling: we throw one dice per tuple
  // then slice the result chunk
  auto& state = downCast<StreamingSampleOperatorState>(state_p);
  idx_t result_count = 0;
  SelectionVector sel(STANDARD_VECTOR_SIZE);
  std::array<double, STANDARD_VECTOR_SIZE> dice;
  state.random.NextRandom(dice.data(), input.size());
  for (idx_t i = 0; i < input.size(); i++) {
    sel.AppendIf(result_count, i, dice[i] <= state.sampling.sample_rate);
  }
  if (result_count > 0) {
    result.Slice(input, sel, result_count);
  }
}

bool PhysicalStreamingSample::ParallelOperator() const {
  if (!sample_options->is_percentage) {
    // Row-count SYSTEM sampling must see the full input stream through a
    // single OperatorState so the rows_seen counter advances globally.
    return false;
  }
  return !sample_options->repeatable;
}

std::unique_ptr<OperatorState> PhysicalStreamingSample::GetOperatorState(
  ExecutionContext& context) const {
  // Non-repeatable parallel: each thread gets a distinct random seed
  // (duckdb#16223)
  const auto seed = ParallelOperator() ? RandomEngine().NextRandomInteger64()
                                       : sample_options->seed.GetIndex();
  return std::make_unique<StreamingSampleOperatorState>(
    ScanSamplingInfo::FromOptions(*sample_options, estimated_cardinality),
    static_cast<int64_t>(seed));
}

OperatorResultType PhysicalStreamingSample::Execute(
  ExecutionContext& context, DataChunk& input, DataChunk& chunk,
  GlobalOperatorState& gstate, OperatorState& state) const {
  switch (sample_options->method) {
    case SampleMethod::BERNOULLI_SAMPLE:
      BernoulliSample(input, chunk, state);
      break;
    case SampleMethod::SYSTEM_SAMPLE:
      if (sample_options->is_percentage) {
        SystemSamplePercent(input, chunk, state);
      } else {
        SystemSampleRows(input, chunk, state);
      }
      break;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Unsupported sample method for streaming sample"));
  }
  return OperatorResultType::NEED_MORE_INPUT;
}

InsertionOrderPreservingMap<std::string>
PhysicalStreamingSample::ParamsToString() const {
  InsertionOrderPreservingMap<std::string> result;
  if (sample_options->is_percentage) {
    result["Sample Method"] =
      absl::StrFormat("%s: %f%%", magic_enum::enum_name(sample_options->method),
                      sample_options->sample_size.GetValue<double>());
  } else {
    result["Sample Method"] =
      absl::StrCat(magic_enum::enum_name(sample_options->method), ": ",
                   sample_options->sample_size.GetValue<int64_t>(), " rows");
  }
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

}  // namespace duckdb
