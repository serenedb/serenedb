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

#include "server/execution/explain/explain_analyze.hpp"

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/collection/column_data_scan_states.hpp"
#include "server/execution/explain/tree_renderer/tree_renderer.hpp"
#include "server/session/profiler/query_profiler.hpp"

namespace duckdb {

void AppendExplainLines(const std::string& text, DataChunk& chunk,
                        ColumnDataCollection& collection) {
  idx_t pos = 0;
  while (pos < text.size()) {
    auto nl = text.find('\n', pos);
    auto line =
      text.substr(pos, nl == std::string::npos ? std::string::npos : nl - pos);
    pos = nl == std::string::npos ? text.size() : nl + 1;
    if (line.empty()) {
      continue;
    }
    chunk.data[0].SetValue(chunk.size(), Value(std::move(line)));
    chunk.SetCardinalityUnsafe(chunk.size() + 1);
    if (chunk.size() == STANDARD_VECTOR_SIZE) {
      collection.Append(chunk);
      chunk.Reset();
    }
  }
}

void AppendExplainOutput(const std::string& text, bool split_lines,
                         DataChunk& chunk, ColumnDataCollection& collection) {
  if (split_lines) {
    AppendExplainLines(text, chunk, collection);
    return;
  }
  auto end = text.find_last_not_of('\n');
  if (end == std::string::npos) {
    return;
  }
  chunk.data[0].SetValue(chunk.size(), Value(text.substr(0, end + 1)));
  chunk.SetCardinalityUnsafe(chunk.size() + 1);
  if (chunk.size() == STANDARD_VECTOR_SIZE) {
    collection.Append(chunk);
    chunk.Reset();
  }
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
class ExplainAnalyzeStateGlobalState : public GlobalSinkState {
 public:
  ExplainAnalyzeStateGlobalState(ClientContext& context,
                                 const std::vector<LogicalType>& types)
    : collection(context, types) {}

  ColumnDataCollection collection;
};

SinkResultType PhysicalExplainAnalyze::Sink(ExecutionContext& context,
                                            DataChunk& chunk,
                                            OperatorSinkInput& input) const {
  return SinkResultType::NEED_MORE_INPUT;
}

SinkFinalizeType PhysicalExplainAnalyze::Finalize(
  Pipeline& pipeline, Event& event, ClientContext& context,
  OperatorSinkFinalizeInput& input) const {
  auto& gstate = downCast<ExplainAnalyzeStateGlobalState>(input.global_state);
  auto& profiler = QueryProfiler::Get(context);
  profiler.FinalizeMetrics();
  auto analyzed_plan = profiler.ToString(format);

  DataChunk chunk;
  chunk.Initialize(Allocator::Get(context), types);
  if (types.size() == 1) {
    auto renderer = TreeRenderer::CreateRenderer(context, format);
    AppendExplainOutput(analyzed_plan, renderer && renderer->RendersLines(),
                        chunk, gstate.collection);
  } else {
    // DuckDB native shape: a single {key, value} row.
    chunk.data[0].SetValue(0, Value("analyzed_plan"));
    chunk.data[1].SetValue(0, Value(std::move(analyzed_plan)));
    chunk.SetCardinalityUnsafe(1);
  }
  gstate.collection.Append(chunk);
  return SinkFinalizeType::READY;
}

std::unique_ptr<GlobalSinkState> PhysicalExplainAnalyze::GetGlobalSinkState(
  ClientContext& context) const {
  return std::make_unique<ExplainAnalyzeStateGlobalState>(context, types);
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class ExplainAnalyzeSourceState : public GlobalSourceState {
 public:
  bool initialized = false;
  ColumnDataScanState scan_state;
};

std::unique_ptr<GlobalSourceState> PhysicalExplainAnalyze::GetGlobalSourceState(
  ClientContext& context) const {
  return std::make_unique<ExplainAnalyzeSourceState>();
}

SourceResultType PhysicalExplainAnalyze::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& input) const {
  auto& gstate = downCast<ExplainAnalyzeStateGlobalState>(*sink_state);
  auto& state = downCast<ExplainAnalyzeSourceState>(input.global_state);
  if (!state.initialized) {
    gstate.collection.InitializeScan(state.scan_state);
    state.initialized = true;
  }
  gstate.collection.Scan(state.scan_state, chunk);
  return chunk.size() == 0 ? SourceResultType::FINISHED
                           : SourceResultType::HAVE_MORE_OUTPUT;
}

}  // namespace duckdb
