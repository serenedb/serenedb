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

#include "iresearch/common/tree_renderer/mermaid_tree_renderer.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <utility>

#include "iresearch/common/string_util.hpp"
#include "iresearch/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "iresearch/execution/operator/join/physical_delim_join.hpp"
#include "iresearch/execution/operator/scan/physical_positional_scan.hpp"
#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/main/query_profiler.hpp"
#include "iresearch/parallel/pipeline.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/utils/utf8_utils.hpp"

namespace duckdb {

void MermaidTreeRenderer::Render(const ProfilingNode& op,
                                 BaseTreeRenderer& ss) {
  auto tree = RenderTree::CreateRenderTree(op);
  ToStream(*tree, ss);
}

static std::string SanitizeMermaidLabel(std::string_view text) {
  std::string result;
  result.reserve(text.size() *
                 2);  // Reserve more space for potential escape sequences
  for (size_t i = 0; i < text.size(); i++) {
    char c = text[i];
    // Escape backticks and quotes
    if (c == '`') {
      result += "\\`";
    } else if (c == '"') {
      result += "\\\"";
    } else if (c == '\\' && i + 1 < text.size() && text[i + 1] == 'n') {
      // Replace literal "\n" with actual newline for Mermaid markdown
      result += "\n\t";
      i++;  // Skip the 'n'
    } else {
      result += c;
    }
  }
  return result;
}

void MermaidTreeRenderer::ToStreamInternal(RenderTree& root,
                                           BaseTreeRenderer& ss) {
  std::vector<std::string> nodes;
  std::vector<std::string> edges;

  for (idx_t y = 0; y < root.height; y++) {
    for (idx_t x = 0; x < root.width; x++) {
      auto node = root.GetNode(x, y);
      if (!node) {
        continue;
      }

      // Build node label with markdown formatting
      auto extra_info = absl::StrJoin(
        node->extra_text, "", [](std::string* out, const auto& item) {
          auto& key = item.first;
          auto& value_raw = item.second;

          auto value = QueryProfiler::JSONSanitize(value_raw.ToString());
          // Add newline and key-value pair
          absl::StrAppend(out, "\n\t", key, ": ", SanitizeMermaidLabel(value));
        });

      // Create node with bold operator name and extra info (trim name to remove
      // trailing spaces)
      auto trimmed_name = node->name;
      absl::StripAsciiWhitespace(&trimmed_name);
      nodes.push_back(absl::StrCat("    node_", x, "_", y, "[\"`**",
                                   SanitizeMermaidLabel(trimmed_name), "**",
                                   extra_info, "`\"]"));

      // Create Edge(s)
      for (auto& coord : node->child_positions) {
        edges.push_back(absl::StrCat("    node_", x, "_", y, " --> node_",
                                     coord.x, "_", coord.y));
      }
    }
  }

  // Output Mermaid flowchart
  ss << "flowchart TD\n";

  // Output nodes
  for (auto& node : nodes) {
    ss << node << "\n\n";
  }

  // Output edges
  for (auto& edge : edges) {
    ss << edge << "\n";
  }
}

std::string MermaidTreeRenderer::RenderProfilerDisabled() {
  return R"(flowchart TD
    node_0_0["`**DISABLED**
Query profiling is disabled.
Use 'PRAGMA enable_profiling;' to enable profiling!`"]
)";
}

}  // namespace duckdb
