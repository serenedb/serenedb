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

#include "server/execution/explain/render_tree.hpp"
#include "server/execution/explain/tree_renderer/tree_renderer.hpp"

namespace duckdb {

class LogicalOperator;
class PhysicalOperator;
class Pipeline;
struct PipelineRenderNode;

class YAMLTreeRenderer : public TreeRenderer {
 public:
  explicit YAMLTreeRenderer() {}
  ~YAMLTreeRenderer() override = default;

 public:
  void Render(const ProfilingNode& op, BaseTreeRenderer& ss) override;

  void ToStreamInternal(RenderTree& root, BaseTreeRenderer& ss) override;
  bool UsesRawKeyNames() override { return false; }

 private:
  void RenderRecursive(RenderTree& node, BaseTreeRenderer& ss, idx_t depth,
                       idx_t x, idx_t y);
};

}  // namespace duckdb
