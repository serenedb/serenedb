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

#include "iresearch/common/tree_renderer/graphviz_tree_renderer.hpp"

#include <absl/strings/str_cat.h>

#include <utility>

#include "iresearch/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "iresearch/execution/operator/join/physical_delim_join.hpp"
#include "iresearch/execution/operator/scan/physical_positional_scan.hpp"
#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/main/query_profiler.hpp"
#include "iresearch/parallel/pipeline.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/utils/utf8_utils.hpp"

namespace duckdb {

void GRAPHVIZTreeRenderer::Render(const ProfilingNode& op,
                                  BaseTreeRenderer& ss) {
  auto tree = RenderTree::CreateRenderTree(op);
  ToStream(*tree, ss);
}

void GRAPHVIZTreeRenderer::ToStreamInternal(RenderTree& root,
                                            BaseTreeRenderer& ss) {
  std::string nodes;
  std::string edges;

  for (idx_t y = 0; y < root.height; y++) {
    for (idx_t x = 0; x < root.width; x++) {
      auto node = root.GetNode(x, y);
      if (!node) {
        continue;
      }

      // Create Node
      absl::StrAppend(&nodes, nodes.empty() ? "" : "\n", "    node_", x, "_", y,
                      " [label=\"", node->name);
      for (auto& item : node->extra_text) {
        absl::StrAppend(&nodes, "\\n───\\n", item.first, ":\\n",
                        QueryProfiler::JSONSanitize(item.second.ToString()));
      }
      nodes += "\"];";

      // Create Edge(s)
      for (auto& coord : node->child_positions) {
        absl::StrAppend(&edges, edges.empty() ? "" : "\n", "    node_", x, "_",
                        y, " -> node_", coord.x, "_", coord.y, ";");
      }
    }
  }

  ss << absl::StrCat(
    "\ndigraph G {\n    node [shape=box, style=rounded, fontname=\"Courier "
    "New\", fontsize=10];\n",
    nodes, "\n", edges, "\n}\n\t");
}

std::string GRAPHVIZTreeRenderer::RenderProfilerDisabled() {
  return R"(
				digraph G {
				    node [shape=box, style=rounded, fontname="Courier New", fontsize=10];
				    node_0_0 [label="Query profiling is disabled. Use 'PRAGMA enable_profiling;' to enable profiling!"];
				}
			)";
}

}  // namespace duckdb
