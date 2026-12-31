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

#include <absl/strings/str_split.h>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/collection/column_data_collection.hpp"
#include "server/execution/collection/column_data_scan_states.hpp"
#include "server/execution/explain/tree_renderer/tree_renderer.hpp"
#include "server/session/profiler/query_profiler.hpp"

namespace duckdb {

void AppendExplainLines(std::string_view text, RowAppender& rows) {
  for (const auto line : absl::StrSplit(text, '\n', absl::SkipEmpty())) {
    rows.Append(Value{line});
  }
}

void AppendExplainOutput(std::string_view text, bool split_lines,
                         RowAppender& rows) {
  if (split_lines) {
    AppendExplainLines(text, rows);
    return;
  }
  const auto end = text.find_last_not_of('\n');
  if (end != std::string_view::npos) {
    rows.Append(Value{text.substr(0, end + 1)});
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

SinkFinalizeType PhysicalExplainAnalyze::Finalize(
  Pipeline& pipeline, Event& event, ClientContext& context,
  OperatorSinkFinalizeInput& input) const {
  auto& gstate = downCast<ExplainAnalyzeStateGlobalState>(input.global_state);
  auto& profiler = QueryProfiler::Get(context);
  profiler.FinalizeMetrics();
  auto analyzed_plan = profiler.ToString(format);

  RowAppender rows{gstate.collection};
  if (types.size() == 1) {
    auto renderer = TreeRenderer::CreateRenderer(context, format);
    AppendExplainOutput(analyzed_plan, renderer && renderer->RendersLines(),
                        rows);
  } else {
    // DuckDB native shape: a single {key, value} row.
    rows.Append(Value{"analyzed_plan"});
    rows.Append(Value{std::move(analyzed_plan)});
  }
  rows.Finish();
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
