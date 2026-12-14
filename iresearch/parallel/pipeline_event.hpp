//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parallel/pipeline_event.hpp
//
//
//===----------------------------------------------------------------------===//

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

} // namespace duckdb
