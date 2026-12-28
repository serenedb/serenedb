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

#include "server/execution/pipeline/base_event.hpp"

namespace duckdb {

BasePipelineEvent::BasePipelineEvent(std::shared_ptr<Pipeline> pipeline_p)
  : Event(pipeline_p->executor), pipeline(std::move(pipeline_p)) {}

BasePipelineEvent::BasePipelineEvent(Pipeline& pipeline_p)
  : Event(pipeline_p.executor), pipeline(pipeline_p.shared_from_this()) {}

}  // namespace duckdb
