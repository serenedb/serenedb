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

#include "iresearch/parallel/pipeline_complete_event.hpp"

#include "iresearch/execution/executor.hpp"

namespace duckdb {

PipelineCompleteEvent::PipelineCompleteEvent(Executor& executor,
                                             bool complete_pipeline_p)
  : Event(executor), complete_pipeline(complete_pipeline_p) {}

void PipelineCompleteEvent::Schedule() {}

void PipelineCompleteEvent::FinalizeFinish() {
  if (complete_pipeline) {
    executor.CompletePipeline();
  }
}

}  // namespace duckdb
