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

#include "server/execution/pipeline/event.hpp"
#include "server/execution/pipeline/pipeline.hpp"

namespace duckdb {

//! A BasePipelineEvent is used as the basis of any event that belongs to a
//! specific pipeline
class BasePipelineEvent : public Event {
 public:
  explicit BasePipelineEvent(std::shared_ptr<Pipeline> pipeline_p)
    : Event(pipeline_p->executor), pipeline(std::move(pipeline_p)) {}
  explicit BasePipelineEvent(Pipeline& pipeline);

  //! The pipeline that this event belongs to
  std::shared_ptr<Pipeline> pipeline;

 protected:
  template<typename T>
  void ScheduleOne() {
    std::vector<std::shared_ptr<Task>> tasks;
    tasks.push_back(std::make_unique<T>(*pipeline, shared_from_this()));
    SetTasks(std::move(tasks));
  }
};

}  // namespace duckdb
