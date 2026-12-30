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

#include "server/execution/pipeline/complete_event.hpp"

#include "server/execution/pipeline/executor.hpp"

namespace duckdb {

void PipelineCompleteEvent::FinalizeFinish() {
  if (complete_pipeline) {
    executor.CompletePipeline();
  }
}

}  // namespace duckdb
