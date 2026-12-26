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

#include <vector>

#include "iresearch/common/constants.hpp"
#include "iresearch/common/render_tree.hpp"
#include "iresearch/common/tree_renderer.hpp"

namespace duckdb {

class LogicalOperator;
class PhysicalOperator;
class Pipeline;
struct PipelineRenderNode;

class JSONTreeRenderer : public TreeRenderer {
 public:
  explicit JSONTreeRenderer() {}
  ~JSONTreeRenderer() override = default;

 public:
  void Render(const ProfilingNode& op, BaseTreeRenderer& ss) override;

  void ToStreamInternal(RenderTree& root, BaseTreeRenderer& ss) override;

  //! Profiler JSON output: the full query profile result tree (with query-level
  //! metrics)
  void RenderProfiler(const QueryProfiler& profiler,
                      BaseTreeRenderer& ss) override;
  std::string RenderProfilerDisabled() override;
};

}  // namespace duckdb
