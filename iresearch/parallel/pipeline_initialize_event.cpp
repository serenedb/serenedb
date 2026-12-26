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

#include "iresearch/parallel/pipeline_initialize_event.hpp"

#include "iresearch/execution/executor.hpp"

namespace duckdb {

PipelineInitializeEvent::PipelineInitializeEvent(
  std::shared_ptr<Pipeline> pipeline_p)
  : BasePipelineEvent(std::move(pipeline_p)) {}

class PipelineInitializeTask : public ExecutorTask {
 public:
  explicit PipelineInitializeTask(Pipeline& pipeline_p,
                                  std::shared_ptr<Event> event_p)
    : ExecutorTask(pipeline_p.executor, std::move(event_p)),
      pipeline(pipeline_p) {}

  Pipeline& pipeline;

 public:
  TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
    if (pipeline.IsExternalInput()) {
      pipeline.PrepareExternalInput();
    } else {
      pipeline.ResetSink();
    }
    event->FinishTask();
    return TaskExecutionResult::TASK_FINISHED;
  }

  std::string TaskType() const override { return "PipelineInitializeTask"; }
};

void PipelineInitializeEvent::Schedule() {
  // needs to spawn a task to get the chain of tasks for the query plan going
  std::vector<std::shared_ptr<Task>> tasks;
  tasks.push_back(
    std::make_unique<PipelineInitializeTask>(*pipeline, shared_from_this()));
  SetTasks(std::move(tasks));
}

void PipelineInitializeEvent::FinishEvent() {}

}  // namespace duckdb
