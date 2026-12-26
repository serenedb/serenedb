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

#include "iresearch/common/render_tree.hpp"
#include "iresearch/common/tree_renderer.hpp"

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
