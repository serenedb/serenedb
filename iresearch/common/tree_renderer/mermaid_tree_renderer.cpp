#include "iresearch/common/tree_renderer/mermaid_tree_renderer.hpp"

#include "iresearch/common/pair.hpp"
#include "iresearch/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "iresearch/execution/operator/join/physical_delim_join.hpp"
#include "iresearch/execution/operator/scan/physical_positional_scan.hpp"
#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/parallel/pipeline.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/main/query_profiler.hpp"
#include "utf8proc_wrapper.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

void MermaidTreeRenderer::Render(const ProfilingNode &op, BaseTreeRenderer &ss) {
	auto tree = RenderTree::CreateRenderTree(op);
	ToStream(*tree, ss);
}

static string SanitizeMermaidLabel(std::string_view text) {
	const auto escaped = static_cast<size_t>(absl::c_count_if(text, [](char c) { return c == '`' || c == '"'; }));
	string result;
	result.resize_and_overwrite(text.size() + escaped, [&](char *out, size_t size) {
		for (size_t i = 0; i < text.size(); i++) {
			char c = text[i];
			// Escape backticks and quotes
			if (c == '`' || c == '"') {
				*out++ = '\\';
				*out++ = c;
			} else if (c == '\\' && i + 1 < text.size() && text[i + 1] == 'n') {
				// Replace literal "\n" with actual newline for Mermaid markdown
				*out++ = '\n';
				*out++ = '\t';
				i++; // Skip the 'n'
			} else {
				*out++ = c;
			}
		}
		return size;
	});
	return result;
}

void MermaidTreeRenderer::ToStreamInternal(RenderTree &root, BaseTreeRenderer &ss) {
	string nodes;
	string edges;

	for (idx_t y = 0; y < root.height; y++) {
		for (idx_t x = 0; x < root.width; x++) {
			auto node = root.GetNode(x, y);
			if (!node) {
				continue;
			}

			// Create node with bold operator name and extra info (trim name to remove trailing spaces)
			absl::StrAppend(&nodes, "    node_", x, "_", y, "[\"`**",
			                SanitizeMermaidLabel(absl::StripAsciiWhitespace(node->name)), "**");
			for (auto &item : node->extra_text) {
				absl::StrAppend(&nodes, "\n\t", item.first, ": ",
				                SanitizeMermaidLabel(QueryProfiler::JSONSanitize(item.second.ToString())));
			}
			nodes += "`\"]\n\n";

			// Create Edge(s)
			for (auto &coord : node->child_positions) {
				absl::StrAppend(&edges, "    node_", x, "_", y, " --> node_", coord.x, "_", coord.y, "\n");
			}
		}
	}

	// Output Mermaid flowchart
	ss << "flowchart TD\n" << nodes << edges;
}

string MermaidTreeRenderer::RenderProfilerDisabled() {
	return R"(flowchart TD
    node_0_0["`**DISABLED**
Query profiling is disabled.
Use 'PRAGMA enable_profiling;' to enable profiling!`"]
)";
}

} // namespace duckdb
