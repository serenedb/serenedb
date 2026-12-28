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

#include "iresearch/parallel/event.hpp"

namespace duckdb {

class Executor;

class PipelineCompleteEvent : public Event {
 public:
  PipelineCompleteEvent(Executor& executor, bool complete_pipeline_p);

  bool complete_pipeline;

 public:
  void Schedule() override;
  void FinalizeFinish() override;
};

}  // namespace duckdb
