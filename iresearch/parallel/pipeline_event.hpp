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

#include "iresearch/parallel/base_pipeline_event.hpp"

namespace duckdb {

//! A PipelineEvent is responsible for scheduling a pipeline
class PipelineEvent : public BasePipelineEvent {
 public:
  explicit PipelineEvent(std::shared_ptr<Pipeline> pipeline);

 public:
  void Schedule() override;
  bool AutoFinishWithoutTasks() const override;
  void FinishEvent() override;
};

}  // namespace duckdb
