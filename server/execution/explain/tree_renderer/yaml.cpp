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

#include "server/execution/explain/tree_renderer/yaml.hpp"

#include <absl/strings/str_split.h>

#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "server/execution/operator.hpp"
#include "server/execution/pipeline/pipeline.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/session/profiler/profiling_node.hpp"

namespace duckdb {

void YAMLTreeRenderer::Render(const ProfilingNode& op, BaseTreeRenderer& ss) {
  auto tree = RenderTree::CreateRenderTree(op);
  ToStream(*tree, ss);
}

void YAMLTreeRenderer::ToStreamInternal(RenderTree& root,
                                        BaseTreeRenderer& ss) {
  RenderRecursive(root, ss, 0, 0, 0);
}

void YAMLTreeRenderer::RenderRecursive(RenderTree& node, BaseTreeRenderer& ss,
                                       idx_t indent, idx_t x, idx_t y) {
  auto node_p = node.GetNode(x, y);
  D_ASSERT(node_p);
  auto& current_node = *node_p;

  ss << std::string(indent, ' ')
     << "- name: " << JSONStringWriter::EscapedString(current_node.name)
     << '\n';

  indent += 2;  // rest attributes should align with leading "- "

  if (!current_node.extra_text.empty()) {
    for (const auto& info : current_node.extra_text) {
      auto& key = info.first;
      auto value = info.second.ToString();
      std::vector<std::string_view> splits =
        absl::StrSplit(value, '\n', absl::SkipEmpty());
      ss << std::string(indent, ' ') << JSONStringWriter::EscapedString(key)
         << ":";
      if (splits.size() > 1) {  // list
        ss << '\n';
        for (const auto& split : splits) {
          ss << std::string(indent + 2, ' ') << "- "
             << JSONStringWriter::EscapedString(split) << '\n';
        }
      } else {
        ss << ' ' << JSONStringWriter::EscapedString(value) << '\n';
      }
    }
  }

  // Render children
  if (!current_node.child_positions.empty()) {
    ss << std::string(indent, ' ') << "children: \n";
    for (const auto& child_pos : current_node.child_positions) {
      RenderRecursive(node, ss, indent + 2, child_pos.x, child_pos.y);
    }
  }
}

}  // namespace duckdb
