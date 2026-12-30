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

#pragma once

#include "server/execution/pipeline/base_event.hpp"

namespace duckdb {

class PipelinePrepareFinishEvent : public BasePipelineEvent {
 public:
  explicit PipelinePrepareFinishEvent(std::shared_ptr<Pipeline> pipeline_p)
    : BasePipelineEvent(std::move(pipeline_p)) {}

 public:
  void Schedule() override;
  void FinishEvent() override {}
};

}  // namespace duckdb
