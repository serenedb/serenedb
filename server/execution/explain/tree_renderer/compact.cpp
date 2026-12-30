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

#include "server/execution/explain/tree_renderer/compact.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/execution/operator.hpp"
#include "server/execution/pipeline/pipeline.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/session/profiler/profiling_node.hpp"
#include "server/session/profiler/query_profiler.hpp"

namespace duckdb {

void CompactTreeRenderer::Render(const ProfilingNode& op,
                                 BaseTreeRenderer& ss) {
  auto tree = RenderTree::CreateRenderTree(op);
  ToStream(*tree, ss);
}

void CompactTreeRenderer::Configure(
  const irs::containers::FlatHashMap<std::string, Value>& settings) {
  for (auto& entry : settings) {
    if (absl::EqualsIgnoreCase(entry.first, "deterministic")) {
      deterministic =
        entry.second.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
    }
  }
}

void CompactTreeRenderer::RenderProfiler(const QueryProfiler& profiler,
                                         BaseTreeRenderer& ss) {
  if (!parts.summary) {
    profiler.RenderProfilingNodeTree(*this, ss);
    return;
  }
  auto& metrics = profiler.GetQueryMetrics();
  auto total_time =
    deterministic ? 0.0 : metrics.GetStringMetricInSeconds("query.total_time");
  const auto& counters = profiler.Counters();
  const auto bytes_read = deterministic ? 0 : counters.bytes_read.load();
  const auto bytes_written = deterministic ? 0 : counters.bytes_written.load();
  ss << "QUERY ("
     << absl::StrCat(
          StringUtil::Format("time=%.4fs", total_time),
          bytes_read > 0 ? ", read=" : "",
          bytes_read > 0
            ? StringUtil::BytesToHumanReadableString(bytes_read, 1000)
            : std::string(),
          bytes_written > 0 ? ", written=" : "",
          bytes_written > 0
            ? StringUtil::BytesToHumanReadableString(bytes_written, 1000)
            : std::string())
     << ")\n";
  profiler.RenderProfilingNodeTree(*this, ss);
}

void CompactTreeRenderer::ToStreamInternal(RenderTree& root,
                                           BaseTreeRenderer& ss) {
  RenderRecursive(root, ss, 0, 0, 0);
}

//! Collapse a (possibly multi-line) property value onto one line, quoted when
//! it holds a separator, a brace or a quote
static std::string CompactValue(const std::string& value) {
  std::string joined;
  for (std::string_view line : absl::StrSplit(value, '\n', absl::SkipEmpty())) {
    auto trimmed = absl::StripAsciiWhitespace(line);
    if (!trimmed.empty()) {
      absl::StrAppend(&joined, joined.empty() ? "" : ", ", trimmed);
    }
  }
  if (joined.find_first_of(";{}\"") == std::string::npos) {
    return joined;
  }
  return absl::StrCat(
    "\"", absl::StrReplaceAll(joined, {{"\\", "\\\\"}, {"\"", "\\\""}}), "\"");
}

static std::string ValueText(const ExplainValue& value, bool deterministic) {
  return deterministic && value.IsTiming() ? StringUtil::FormatTiming(0)
                                           : value.ToString();
}

static std::string CompactAttributes(const ExplainNode& node,
                                     bool deterministic) {
  return absl::StrJoin(
    node.attributes, "; ", [deterministic](std::string* out, const auto& attr) {
      absl::StrAppend(out, attr.first, ": ",
                      CompactValue(ValueText(attr.second, deterministic)));
    });
}

static void RenderExplainNode(const ExplainNode& node, BaseTreeRenderer& ss,
                              idx_t depth, bool deterministic) {
  ss << std::string(depth * 2, ' ') << node.label;
  if (!node.attributes.empty()) {
    ss << " {" << CompactAttributes(node, deterministic) << "}";
  }
  ss << '\n';
  for (auto& child : node.children) {
    RenderExplainNode(child, ss, depth + 1, deterministic);
  }
}

static void RenderStructured(const std::string& key, const ExplainValue& value,
                             BaseTreeRenderer& ss, idx_t depth,
                             bool deterministic) {
  auto& node = value.Structured();
  ss << std::string(depth * 2, ' ') << key << ":";
  if (!value.IsSection()) {
    ss << '\n';
    RenderExplainNode(node, ss, depth + 1, deterministic);
    return;
  }
  if (!node.attributes.empty()) {
    ss << " " << CompactAttributes(node, deterministic);
  }
  ss << '\n';
  for (auto& child : node.children) {
    RenderExplainNode(child, ss, depth + 1, deterministic);
  }
}

void CompactTreeRenderer::RenderRecursive(RenderTree& tree,
                                          BaseTreeRenderer& ss, idx_t depth,
                                          idx_t x, idx_t y) {
  auto node_p = tree.GetNode(x, y);
  D_ASSERT(node_p);
  auto& node = *node_p;

  // the row counts and timing go in parentheses right after the name, the
  // remaining properties follow
  std::string stats;
  std::string properties;
  std::vector<
    std::pair<std::string, std::reference_wrapper<const ExplainValue>>>
    structured;
  for (auto& entry : node.extra_text) {
    auto& key = entry.first;
    if (entry.second.empty()) {
      continue;
    }
    auto display_key =
      absl::StartsWith(key, "__")
        ? StringUtil::Title(absl::StrReplaceAll(
            absl::StrReplaceAll(key, {{"__", ""}}), {{"_", " "}}))
        : key;
    if (entry.second.IsStructured()) {
      structured.emplace_back(std::move(display_key), entry.second);
      continue;
    }
    auto value = ValueText(entry.second, deterministic);
    if (key == RenderTreeNode::CARDINALITY) {
      absl::StrAppend(&stats, stats.empty() ? "" : ", ", "rows=", value);
    } else if (key == RenderTreeNode::ESTIMATED_CARDINALITY) {
      absl::StrAppend(&stats, stats.empty() ? "" : ", ", "est=", value);
    } else if (key == RenderTreeNode::TIMING) {
      absl::StrAppend(&stats, stats.empty() ? "" : ", ", "time=",
                      deterministic ? std::string_view{"0.000000s"} : value);
    } else {
      absl::StrAppend(&properties, properties.empty() ? "" : "; ", display_key,
                      ": ", CompactValue(value));
    }
  }

  ss << std::string(depth * 2, ' ') << node.name;
  if (!stats.empty()) {
    ss << " (" << stats << ")";
  }
  if (!properties.empty()) {
    ss << " " << properties;
  }
  ss << '\n';
  for (auto& entry : structured) {
    RenderStructured(entry.first, entry.second.get(), ss, depth + 1,
                     deterministic);
  }

  for (auto& child_pos : node.child_positions) {
    RenderRecursive(tree, ss, depth + 1, child_pos.x, child_pos.y);
  }
}

}  // namespace duckdb
