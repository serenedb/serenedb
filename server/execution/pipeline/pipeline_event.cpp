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

#include "server/execution/pipeline/pipeline_event.hpp"

#include "server/execution/pipeline/executor.hpp"

namespace duckdb {

PipelineEvent::PipelineEvent(std::shared_ptr<Pipeline> pipeline_p)
  : BasePipelineEvent(std::move(pipeline_p)) {}

void PipelineEvent::Schedule() {
  auto event = shared_from_this();
  auto& executor = pipeline->executor;
  try {
    pipeline->Schedule(event);
    D_ASSERT(total_tasks > 0 || pipeline->IsExternalInput());
  } catch (std::exception& ex) {
    executor.PushError(ErrorData(ex));
  } catch (...) {  // LCOV_EXCL_START
    executor.PushError(
      ErrorData("Unknown exception while calling pipeline->Schedule(event)!"));
  }  // LCOV_EXCL_STOP
}

bool PipelineEvent::AutoFinishWithoutTasks() const {
  return !pipeline->IsExternalInput();
}

void PipelineEvent::FinishEvent() { pipeline->ReleaseThreadMemory(); }

}  // namespace duckdb
