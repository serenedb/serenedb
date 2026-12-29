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

namespace duckdb {

PhysicalStreamingSample::PhysicalStreamingSample(
  PhysicalPlan& physical_plan, std::vector<LogicalType> types,
  std::unique_ptr<SampleOptions> options, idx_t estimated_cardinality)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::STREAMING_SAMPLE,
                     std::move(types), estimated_cardinality),
    sample_options(std::move(options)),
    percentage(0.0),
    rows(0) {
  physical_plan.AddSample(*sample_options);
  if (sample_options->is_percentage) {
    percentage = sample_options->sample_size.GetValue<double>() / 100;
  } else {
    // Convert target row count to a sampling rate.
    // Prefer the pre-calculated sample_rate from the planner if available
    // (ensures consistency with pushdown path), otherwise derive from
    // estimated_cardinality. Fallback to 1.0 (take all rows) if no estimate is
    // available.
    rows = NumericCast<idx_t>(sample_options->sample_size.GetValue<int64_t>());
    if (sample_options->sample_rate > 0) {
      percentage = sample_options->sample_rate;
    } else if (estimated_cardinality > 0) {
      percentage =
        static_cast<double>(rows) / static_cast<double>(estimated_cardinality);
    } else {
      percentage = 1.0;
    }
    percentage = std::min(std::max(percentage, 0.0), 1.0);
  }
}

//===--------------------------------------------------------------------===//
// Operator
//===--------------------------------------------------------------------===//
class StreamingSampleOperatorState : public OperatorState {
 public:
  explicit StreamingSampleOperatorState(int64_t seed)
    : random(seed), system_rows_seen(0) {}

  RandomEngine random;

  // Counters for row-count SYSTEM sampling.
  idx_t system_rows_seen;
  double system_sample_phase = 0.0;

  bool takes_vector = false;
  idx_t left_in_vector = 0;
};

void PhysicalStreamingSample::SystemSamplePercent(
  DataChunk& input, DataChunk& result, OperatorState& state_p) const {
  // system sampling: we throw one dice per vector
  auto& state = downCast<StreamingSampleOperatorState>(state_p);
  if (!sample_options->repeatable) {
    if (state.random.NextRandom() <= percentage) {
      result.Reference(input);
    }
    return;
  }
  idx_t result_count = 0;
  SelectionVector sel;
  for (idx_t begin = 0; begin < input.size();) {
    if (state.left_in_vector == 0) {
      state.takes_vector = state.random.NextRandom() <= percentage;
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
  double rate = percentage;
  if (rate <= 0) {
    return;
  }
  if (rate >= 1) {
    result.Reference(input);
    return;
  }

  // Emit a row whenever rows_seen * rate crosses the next integer threshold.
  // Using a fresh multiply per row (rather than an accumulated sum) avoids
  // floating-point drift where repeated additions of rate never quite reach
  // a whole number (e.g. 10000 * 0.0001 < 1.0). The phase makes seeds affect
  // where the systematic sample starts.
  auto& state = downCast<StreamingSampleOperatorState>(state_p);
  idx_t result_count = 0;
  SelectionVector sel(input.size());
  for (idx_t i = 0; i < input.size(); i++) {
    auto before =
      std::floor(LossyNumericCast<double>(state.system_rows_seen) * rate +
                 state.system_sample_phase);
    state.system_rows_seen++;
    auto after =
      std::floor(LossyNumericCast<double>(state.system_rows_seen) * rate +
                 state.system_sample_phase);
    if (after > before) {
      sel.set_index(result_count++, i);
    }
  }
  if (result_count > 0) {
    result.Slice(input, sel, result_count);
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
    sel.AppendIf(result_count, i, dice[i] <= percentage);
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
  if (!ParallelOperator()) {
    auto state = std::make_unique<StreamingSampleOperatorState>(
      static_cast<int64_t>(sample_options->seed.GetIndex()));
    if (!sample_options->is_percentage) {
      state->system_sample_phase = state->random.NextRandom();
    }
    return state;
  }
  // Non-repeatable parallel: each thread gets a distinct random seed
  // (duckdb#16223)
  RandomEngine random;
  return std::make_unique<StreamingSampleOperatorState>(
    static_cast<int64_t>(random.NextRandomInteger64()));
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
                      100 * percentage);
  } else {
    result["Sample Method"] = absl::StrCat(
      magic_enum::enum_name(sample_options->method), ": ", rows, " rows");
  }
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

}  // namespace duckdb
