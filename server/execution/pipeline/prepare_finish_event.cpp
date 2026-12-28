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

#include "server/execution/pipeline/prepare_finish_event.hpp"

namespace duckdb {

PipelinePrepareFinishEvent::PipelinePrepareFinishEvent(
  std::shared_ptr<Pipeline> pipeline_p)
  : BasePipelineEvent(std::move(pipeline_p)) {}

class PipelinePreFinishTask : public ExecutorTask {
 public:
  explicit PipelinePreFinishTask(Pipeline& pipeline_p,
                                 std::shared_ptr<Event> event_p)
    : ExecutorTask(pipeline_p.executor, std::move(event_p)),
      pipeline(pipeline_p) {}

  Pipeline& pipeline;

 public:
  TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
    pipeline.PrepareFinalize();
    event->FinishTask();
    return TaskExecutionResult::TASK_FINISHED;
  }

  std::string TaskType() const override { return "PipelinePreFinishTask"; }
};

void PipelinePrepareFinishEvent::Schedule() {
  std::vector<std::shared_ptr<Task>> tasks;
  tasks.push_back(
    std::make_unique<PipelinePreFinishTask>(*pipeline, shared_from_this()));
  SetTasks(std::move(tasks));
}

void PipelinePrepareFinishEvent::FinishEvent() {}

}  // namespace duckdb
