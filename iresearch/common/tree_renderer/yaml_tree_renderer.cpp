#include "iresearch/common/tree_renderer/yaml_tree_renderer.hpp"

#include "iresearch/main/profiler/profiling_node.hpp"
#include "iresearch/common/json_document.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/parallel/pipeline.hpp"
#include "iresearch/planner/logical_operator.hpp"

#include <absl/strings/str_split.h>

namespace duckdb {

void YAMLTreeRenderer::Render(const ProfilingNode &op, BaseTreeRenderer &ss) {
	auto tree = RenderTree::CreateRenderTree(op);
	ToStream(*tree, ss);
}

void YAMLTreeRenderer::ToStreamInternal(RenderTree &root, BaseTreeRenderer &ss) {
	RenderRecursive(root, ss, 0, 0, 0);
}

void YAMLTreeRenderer::RenderRecursive(RenderTree &node, BaseTreeRenderer &ss, idx_t indent, idx_t x, idx_t y) {
	auto node_p = node.GetNode(x, y);
	D_ASSERT(node_p);
	auto &current_node = *node_p;

	ss << string(indent, ' ') << "- name: " << JSONStringWriter::EscapedString(current_node.name) << '\n';

	indent += 2; // rest attributes should align with leading "- "

	if (!current_node.extra_text.empty()) {
		for (const auto &info : current_node.extra_text) {
			auto &key = info.first;
			auto value = info.second.ToString();
			vector<std::string_view> splits = absl::StrSplit(value, '\n', absl::SkipEmpty());
			ss << string(indent, ' ') << JSONStringWriter::EscapedString(key) << ":";
			if (splits.size() > 1) { // list
				ss << '\n';
				for (const auto &split : splits) {
					ss << string(indent + 2, ' ') << "- " << JSONStringWriter::EscapedString(split) << '\n';
				}
			} else {
				ss << ' ' << JSONStringWriter::EscapedString(value) << '\n';
			}
		}
	}

	// Render children
	if (!current_node.child_positions.empty()) {
		ss << string(indent, ' ') << "children: \n";
		for (const auto &child_pos : current_node.child_positions) {
			RenderRecursive(node, ss, indent + 2, child_pos.x, child_pos.y);
		}
	}
}

} // namespace duckdb
