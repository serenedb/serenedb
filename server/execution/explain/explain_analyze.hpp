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

#include "server/execution/operator.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/session/profiler/print_format.hpp"

namespace duckdb {

class ColumnDataCollection;

//! Splits `text` on newlines (skipping empty lines) and appends each line as a
//! Value in column 0 of `chunk`; whenever the chunk fills up it is flushed to
//! `collection` and reset. The caller flushes the final partial chunk.
void AppendExplainLines(const std::string& text, DataChunk& chunk,
                        ColumnDataCollection& collection);
void AppendExplainOutput(const std::string& text, bool split_lines,
                         DataChunk& chunk, ColumnDataCollection& collection);

class PhysicalExplainAnalyze : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::EXPLAIN_ANALYZE;

 public:
  PhysicalExplainAnalyze(PhysicalPlan& physical_plan,
                         std::vector<LogicalType> types,
                         ProfilerPrintFormat format)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXPLAIN_ANALYZE,
                       std::move(types), 1),
      format(std::move(format)) {}

 public:
  ProfilerPrintFormat format;

 public:
  // Source interface
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context) const override;
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;

  bool IsSource() const override { return true; }

 public:
  // Sink Interface
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) const override {
    return SinkResultType::NEED_MORE_INPUT;
  }
  SinkFinalizeType Finalize(Pipeline& pipeline, Event& event,
                            ClientContext& context,
                            OperatorSinkFinalizeInput& input) const override;

  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context) const override;

  bool IsSink() const override { return true; }

  bool ParallelSink() const override { return true; }
};

}  // namespace duckdb
