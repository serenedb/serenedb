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

#include "server/execution/explain/tree_renderer/graphviz.hpp"

#include <absl/strings/str_cat.h>

#include <utility>

#include "iresearch/utils/icu/utf8_utils.hpp"
#include "server/execution/aggregate/hash_aggregate.hpp"
#include "server/execution/operator.hpp"
#include "server/execution/pipeline/pipeline.hpp"
#include "server/execution/scan/positional_scan.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/session/profiler/query_profiler.hpp"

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
