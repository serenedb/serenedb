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

#include <string>
#include <utility>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "server/execution/explain/render_tree.hpp"
#include "server/execution/explain/tree_renderer/tree_renderer.hpp"

namespace duckdb {

class LogicalOperator;
class PhysicalOperator;
class Pipeline;
struct PipelineRenderNode;

class HTMLTreeRenderer : public TreeRenderer {
 public:
  explicit HTMLTreeRenderer() {}
  ~HTMLTreeRenderer() override = default;

 public:
  void Render(const ProfilingNode& op, BaseTreeRenderer& ss) override;

  void ToStreamInternal(RenderTree& root, BaseTreeRenderer& ss) override;

  //! Capture the query-level summary metrics (real/CPU time, bytes
  //! read/written) before rendering the node tree.
  void RenderProfiler(const QueryProfiler& profiler,
                      BaseTreeRenderer& ss) override;

  //! Keep the internal
  //! "__cardinality__"/"__timing__"/"__estimated_cardinality__" keys raw so
  //! they can be surfaced as dedicated metrics in the viewer rather than as
  //! generic detail rows.
  bool UsesRawKeyNames() override { return true; }

  std::string RenderProfilerDisabled() override;

 protected:
  //! Pretty-print the query SQL before it is highlighted. The base renderer
  //! returns it unchanged; the CLI overrides this to run duckdb_format_sql,
  //! which requires the autocomplete extension and so cannot live in core.
  virtual std::string FormatSQL(const std::string& sql) { return sql; }

 private:
  //! Query-level summary, populated by RenderProfiler (EXPLAIN ANALYZE /
  //! profiling) and shown in the header.
  bool has_query_metrics = false;
  double query_real_time = 0;
  double query_cpu_time = 0;
  idx_t query_bytes_read = 0;
  idx_t query_bytes_written = 0;
  //! The query text, shown as an (expandable) preview.
  std::string query_sql;
  //! All string-keyed phase timings
  //! (parser/planner/optimizer/physical_planner/...), in seconds; cascaded in
  //! the UI.
  std::vector<std::pair<std::string, double>> query_timings;
};

}  // namespace duckdb
