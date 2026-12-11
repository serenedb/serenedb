#include "iresearch/common/tree_renderer/graphviz_tree_renderer.hpp"

#include "iresearch/common/pair.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "iresearch/execution/operator/join/physical_delim_join.hpp"
#include "iresearch/execution/operator/scan/physical_positional_scan.hpp"
#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/parallel/pipeline.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/main/query_profiler.hpp"
#include "utf8proc_wrapper.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

void GRAPHVIZTreeRenderer::Render(const ProfilingNode &op, BaseTreeRenderer &ss) {
	auto tree = RenderTree::CreateRenderTree(op);
	ToStream(*tree, ss);
}

void GRAPHVIZTreeRenderer::ToStreamInternal(RenderTree &root, BaseTreeRenderer &ss) {
	vector<string> nodes;
	vector<string> edges;

	for (idx_t y = 0; y < root.height; y++) {
		for (idx_t x = 0; x < root.width; x++) {
			auto node = root.GetNode(x, y);
			if (!node) {
				continue;
			}

			// Create Node
			vector<string> body;
			body.reserve(node->extra_text.size() + 1);
			body.push_back(node->name);
			for (auto &item : node->extra_text) {
				body.push_back(absl::StrCat(item.first, ":\\n", QueryProfiler::JSONSanitize(item.second.ToString())));
			}
			nodes.push_back(
			    absl::StrCat("    node_", x, "_", y, " [label=\"", absl::StrJoin(body, "\\n───\\n"), "\"];"));

			// Create Edge(s)
			for (auto &coord : node->child_positions) {
				edges.push_back(absl::StrCat("    node_", x, "_", y, " -> node_", coord.x, "_", coord.y, ";"));
			}
		}
	}

	ss << absl::StrCat("\ndigraph G {\n    node [shape=box, style=rounded, fontname=\"Courier New\", fontsize=10];\n",
	                   absl::StrJoin(nodes, "\n"), "\n", absl::StrJoin(edges, "\n"), "\n}\n\t");
}

string GRAPHVIZTreeRenderer::RenderProfilerDisabled() {
	return R"(
				digraph G {
				    node [shape=box, style=rounded, fontname="Courier New", fontsize=10];
				    node_0_0 [label="Query profiling is disabled. Use 'PRAGMA enable_profiling;' to enable profiling!"];
				}
			)";
}

} // namespace duckdb
