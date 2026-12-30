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

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "server/execution/explain/render_tree.hpp"
#include "server/execution/explain/tree_renderer/tree_renderer.hpp"

namespace duckdb {

class LogicalOperator;
class PhysicalOperator;
class Pipeline;

//! Renders a plan as indented text with one operator per line: the name, the
//! cardinality/timing in parentheses and the operator's properties separated by
//! semicolons, with its trees and sections indented below it. Meant for machine
//! consumers (e.g. AI coding agents) that read the plan as text, where the
//! box-drawing tree is expensive and the JSON/YAML formats are verbose.
class CompactTreeRenderer : public TreeRenderer {
 public:
  explicit CompactTreeRenderer() {}
  ~CompactTreeRenderer() override = default;

 public:
  bool RendersLines() override { return true; }

  //! A summary line (total time, bytes read/written) before the tree - also
  //! when there is no tree, e.g. a count(*) answered from metadata
  void RenderProfiler(const QueryProfiler& profiler,
                      BaseTreeRenderer& ss) override;

  void Render(const ProfilingNode& op, BaseTreeRenderer& ss) override;

  void ToStreamInternal(RenderTree& root, BaseTreeRenderer& ss) override;
  bool UsesRawKeyNames() override { return true; }

  //! "deterministic": every timing prints as zero and the bytes read/written
  //! are left out, as in the text renderer
  void Configure(
    const irs::containers::FlatHashMap<std::string, Value>& settings) override;

 private:
  void RenderRecursive(RenderTree& node, BaseTreeRenderer& ss, idx_t depth,
                       idx_t x, idx_t y);

  bool deterministic = false;
};

}  // namespace duckdb
