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

#include "iresearch/execution/operator/helper/physical_reservoir_sample.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/atomic.hpp"
#include "iresearch/execution/physical_plan_generator.hpp"
#include "iresearch/execution/reservoir_sample.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

PhysicalReservoirSample::PhysicalReservoirSample(
  PhysicalPlan& physical_plan, std::vector<LogicalType> types,
  std::unique_ptr<SampleOptions> options_p, idx_t estimated_cardinality,
  bool fills_vectors)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::RESERVOIR_SAMPLE,
                     std::move(types), estimated_cardinality),
    options(std::move(options_p)),
    fills_vectors(fills_vectors) {
  physical_plan.AddSample(*options);
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//

class SampleGlobalSinkState : public GlobalSinkState {
 public:
  explicit SampleGlobalSinkState(Allocator& allocator, SampleOptions& options) {
    if (options.is_percentage) {
      auto percentage = options.sample_size.GetValue<double>();
      if (percentage == 0) {
        return;
      }
      sample = std::make_unique<ReservoirSamplePercentage>(
        allocator, percentage, static_cast<int64_t>(options.seed.GetIndex()));
    } else {
      auto size = NumericCast<idx_t>(options.sample_size.GetValue<int64_t>());
      if (size == 0) {
        return;
      }
      sample = std::make_unique<ReservoirSample>(
        allocator, size, static_cast<int64_t>(options.seed.GetIndex()));
    }
  }

  bool TakesAnyChunk() const {
    return sample->type == SampleType::RESERVOIR_SAMPLE &&
           downCast<ReservoirSample>(*sample).GetSamplingState() ==
             SamplingState::RESERVOIR;
  }
  void AddFullVectors(Allocator& allocator, DataChunk& chunk) {
    if (rest.size() == 0 &&
        (chunk.size() == STANDARD_VECTOR_SIZE || TakesAnyChunk())) {
      sample->AddToReservoir(chunk);
      return;
    }
    if (rest.ColumnCount() == 0) {
      rest.Initialize(allocator, chunk.GetTypes());
    }
    for (idx_t begin = 0; begin < chunk.size();) {
      const auto count = std::min<idx_t>(chunk.size() - begin,
                                         STANDARD_VECTOR_SIZE - rest.size());
      rest.Append(chunk, SelectionVector(begin, count), count);
      begin += count;
      if (rest.size() == STANDARD_VECTOR_SIZE) {
        AddRest();
        if (begin < chunk.size() && TakesAnyChunk()) {
          chunk.Slice(SelectionVector(begin, chunk.size() - begin),
                      chunk.size() - begin);
          sample->AddToReservoir(chunk);
          return;
        }
      }
    }
  }
  void AddRest() {
    sample->AddToReservoir(rest);
    rest.Reset();
  }

  //! The lock for updating the global aggoregate state
  //! Also used to update the global sample when percentages are used
  absl::Mutex lock;
  //! The reservoir sample
  std::unique_ptr<BlockingSample> sample;
  DataChunk rest;
};

std::unique_ptr<GlobalSinkState> PhysicalReservoirSample::GetGlobalSinkState(
  ClientContext& context) const {
  return std::make_unique<SampleGlobalSinkState>(Allocator::Get(context),
                                                 *options);
}

SinkResultType PhysicalReservoirSample::Sink(ExecutionContext& context,
                                             DataChunk& chunk,
                                             OperatorSinkInput& input) const {
  auto& global_state = downCast<SampleGlobalSinkState>(input.global_state);
  // Percentage only has a global sample.
  absl::MutexLock glock(global_state.lock);
  if (!global_state.sample) {
    // always gather full thread percentage
    auto& allocator = Allocator::Get(context.client);
    if (options->is_percentage) {
      double percentage = options->sample_size.GetValue<double>();
      if (percentage == 0) {
        return SinkResultType::FINISHED;
      }
      global_state.sample = std::make_unique<ReservoirSamplePercentage>(
        allocator, percentage, static_cast<int64_t>(options->seed.GetIndex()));
    } else {
      idx_t num_samples = options->sample_size.GetValue<idx_t>();
      if (num_samples == 0) {
        return SinkResultType::FINISHED;
      }
      global_state.sample = std::make_unique<ReservoirSample>(
        allocator, num_samples, static_cast<int64_t>(options->seed.GetIndex()));
    }
  }
  if (fills_vectors) {
    global_state.AddFullVectors(Allocator::Get(context.client), chunk);
  } else {
    global_state.sample->AddToReservoir(chunk);
  }
  return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType PhysicalReservoirSample::Combine(
  ExecutionContext& context, OperatorSinkCombineInput& input) const {
  return SinkCombineResultType::FINISHED;
}

SinkFinalizeType PhysicalReservoirSample::Finalize(
  Pipeline& pipeline, Event& event, ClientContext& context,
  OperatorSinkFinalizeInput& input) const {
  auto& gstate = downCast<SampleGlobalSinkState>(input.global_state);
  if (gstate.rest.size() != 0) {
    gstate.AddRest();
  }
  return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class SampleGlobalSourceState : public GlobalSourceState {
 public:
  std::atomic<idx_t> total_rows{0};
  std::atomic<idx_t> rows_scanned{0};
  std::atomic<bool> finished{false};
};

std::unique_ptr<GlobalSourceState>
PhysicalReservoirSample::GetGlobalSourceState(ClientContext& context) const {
  return std::make_unique<SampleGlobalSourceState>();
}

ProgressData PhysicalReservoirSample::GetProgress(
  ClientContext& context, GlobalSourceState& gstate) const {
  auto& state = downCast<SampleGlobalSourceState>(gstate);
  if (state.finished.load(std::memory_order_relaxed)) {
    return ProgressData{1.0, 1.0, false};
  }
  auto total_rows = state.total_rows.load(std::memory_order_relaxed);
  if (total_rows == 0) {
    return ProgressData{0.0, 1.0, false};
  }
  auto rows_scanned = std::min<idx_t>(
    state.rows_scanned.load(std::memory_order_relaxed), total_rows);
  return ProgressData{double(rows_scanned), double(total_rows), false};
}

void PhysicalReservoirSample::SourceFinished(ClientContext& context,
                                             GlobalSourceState& gstate) const {
  downCast<SampleGlobalSourceState>(gstate).finished = true;
}

SourceResultType PhysicalReservoirSample::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& input) const {
  auto& sink = downCast<SampleGlobalSinkState>(*this->sink_state);
  auto& state = downCast<SampleGlobalSourceState>(input.global_state);
  absl::MutexLock glock(sink.lock);
  if (!sink.sample) {
    state.finished = true;
    return SourceResultType::FINISHED;
  }
  auto sample_chunk = sink.sample->GetChunk();

  if (!sample_chunk) {
    state.finished = true;
    return SourceResultType::FINISHED;
  }
  if (state.total_rows == 0) {
    auto remaining =
      options->is_percentage
        ? downCast<ReservoirSamplePercentage>(*sink.sample)
            .GetActiveSampleCount()
        : downCast<ReservoirSample>(*sink.sample).GetActiveSampleCount();
    state.total_rows = sample_chunk->size() + remaining;
  }
  chunk.Move(*sample_chunk);
  state.rows_scanned.fetch_add(chunk.size(), std::memory_order_relaxed);

  return SourceResultType::HAVE_MORE_OUTPUT;
}

InsertionOrderPreservingMap<std::string>
PhysicalReservoirSample::ParamsToString() const {
  InsertionOrderPreservingMap<std::string> result;
  result["Sample Size"] = absl::StrCat(options->sample_size.ToString(),
                                       options->is_percentage ? "%" : " rows");
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

}  // namespace duckdb
