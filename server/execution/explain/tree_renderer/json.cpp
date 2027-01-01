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

#include "server/execution/explain/tree_renderer/json.hpp"

#include <absl/strings/str_split.h>

#include <iterator>
#include <string_view>
#include <utility>

#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/json/document.hpp"
#include "server/execution/aggregate/hash_aggregate.hpp"
#include "server/execution/operator.hpp"
#include "server/execution/pipeline/pipeline.hpp"
#include "server/execution/scan/positional_scan.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/session/profiler/query_profiler.hpp"

namespace duckdb {

void JSONTreeRenderer::Render(const ProfilingNode& op, BaseTreeRenderer& ss) {
  auto tree = RenderTree::CreateRenderTree(op);
  ToStream(*tree, ss);
}

void JSONTreeRenderer::WriteLines(JSONStringWriter& writer,
                                  std::string_view text) {
  const auto lines = absl::StrSplit(text, '\n', absl::SkipEmpty());
  if (std::distance(lines.begin(), lines.end()) > 1) {
    writer.StartArray();
    for (const std::string_view line : lines) {
      writer.String(line);
    }
    writer.EndArray();
  } else {
    writer.String(text);
  }
}

static void RenderExplainNode(JSONStringWriter& writer,
                              const ExplainNode& node) {
  writer.StartObject();
  if (!node.label.empty()) {
    writer.Key("name");
    writer.String(node.label);
  }
  for (auto& attr : node.attributes) {
    writer.Key(attr.first);
    writer.String(attr.second.ToString());
  }
  if (!node.children.empty()) {
    writer.Key("children");
    writer.StartArray();
    for (auto& child : node.children) {
      RenderExplainNode(writer, child);
    }
    writer.EndArray();
  }
  writer.EndObject();
}

static void RenderRecursive(JSONStringWriter& writer, RenderTree& tree, idx_t x,
                            idx_t y) {
  auto node_p = tree.GetNode(x, y);
  D_ASSERT(node_p);
  auto& node = *node_p;

  writer.StartObject();
  writer.Key("name");
  writer.String(node.name);
  writer.Key("children");
  writer.StartArray();
  for (auto& child_pos : node.child_positions) {
    RenderRecursive(writer, tree, child_pos.x, child_pos.y);
  }
  writer.EndArray();
  writer.Key("extra_info");
  writer.StartObject();
  for (auto& [key, value] : node.extra_text) {
    writer.Key(key);
    if (value.IsStructured()) {
      RenderExplainNode(writer, value.Structured());
    } else {
      JSONTreeRenderer::WriteLines(writer, value.Scalar());
    }
  }
  writer.EndObject();
  writer.EndObject();
}

void JSONTreeRenderer::ToStreamInternal(RenderTree& root,
                                        BaseTreeRenderer& ss) {
  JSONStringWriter writer(JSONWriteFlags::ALLOW_INF_AND_NAN |
                          JSONWriteFlags::PRETTY);
  writer.StartArray();
  RenderRecursive(writer, root, 0, 0);
  writer.EndArray();
  ss << writer.ToString();
}

void JSONTreeRenderer::RenderProfiler(const QueryProfiler& profiler,
                                      BaseTreeRenderer& ss) {
  // the JSON profiler output is the full query profile result tree (including
  // query-level metrics)
  ss << profiler.ToJSON(parts);
}

}  // namespace duckdb
