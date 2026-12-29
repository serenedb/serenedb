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

#include "server/execution/explain/tree_renderer/html.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>
#include <fast_float/fast_float.h>

#include <limits>

#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/utils/string/util.hpp"
#include "server/execution/explain/tree_renderer/html_template.hpp"
#include "server/parser/parser.hpp"
#include "server/session/profiler/query_profiler.hpp"

namespace duckdb {

void HTMLTreeRenderer::Render(const ProfilingNode& op, BaseTreeRenderer& ss) {
  auto tree = RenderTree::CreateRenderTree(op);
  ToStream(*tree, ss);
}

//! Map an operator name (and, for leaves, its details) to a coarse "kind" used
//! for colour-coding in the UI. Mirrors the classification used by the text
//! renderer.
static const char* ClassifyKind(
  const std::string& name, bool is_leaf,
  const InsertionOrderPreservingMap<ExplainValue>& extra) {
  // CTE first: CTE_SCAN contains "SCAN" but should be classified as a CTE
  // operator
  if (absl::StrContains(name, "CTE")) {
    return "cte";
  }
  if (absl::StrContains(name, "SCAN") || absl::StrContains(name, "GET")) {
    return "scan";
  }
  if (absl::StrContains(name, "JOIN") || name == "CROSS_PRODUCT") {
    return "join";
  }
  if (absl::StrContains(name, "WINDOW")) {
    return "window";
  }
  if (absl::StrContains(name, "AGGREGATE") ||
      absl::StrContains(name, "GROUP_BY") ||
      absl::StrContains(name, "DISTINCT")) {
    return "aggregate";
  }
  if (absl::StrContains(name, "ORDER_BY") || absl::StrContains(name, "TOP_N")) {
    return "order";
  }
  if (absl::StrContains(name, "PROJECTION")) {
    return "projection";
  }
  if (absl::StrContains(name, "UNION")) {
    return "union";
  }
  if (absl::StrContains(name, "FILTER")) {
    return "filter";
  }
  if (is_leaf) {
    for (auto& entry : extra) {
      if (entry.first == "Table" || entry.first == "Function") {
        return "scan";
      }
    }
  }
  return "generic";
}

static int64_t ParseCardinality(std::string_view text) {
  int64_t result = 0;
  if (fast_float::from_chars(text.data(), text.data() + text.size(), result)
        .ec == std::errc::result_out_of_range) {
    return text.starts_with('-') ? std::numeric_limits<int64_t>::min()
                                 : std::numeric_limits<int64_t>::max();
  }
  return result;
}

//! Prettify a leftover internal key (e.g. "__some_metric__" -> "Some Metric").
//! Regular keys are returned unchanged.
static std::string PrettifyKey(const std::string& key) {
  if (!absl::StartsWith(key, "__")) {
    return key;
  }
  return StringUtil::Title(
    absl::StrReplaceAll(absl::StrReplaceAll(key, {{"__", ""}}), {{"_", " "}}));
}

static JSONBuildValue* BuildNodeJSON(JSONBuilder& builder, RenderTree& tree,
                                     idx_t x, idx_t y, double& total_time,
                                     bool& has_timing) {
  auto node_p = tree.GetNode(x, y);
  D_ASSERT(node_p);
  auto& node = *node_p;

  auto obj = builder.Object();
  JSONBuilder::Add(*obj, "name", builder.String(node.name));

  bool is_leaf = node.child_positions.empty();
  JSONBuilder::Add(
    *obj, "kind",
    builder.String(ClassifyKind(node.name, is_leaf, node.extra_text)));

  auto details = builder.Array();
  for (auto& entry : node.extra_text) {
    auto& key = entry.first;
    auto value = entry.second.ToString();
    if (key == RenderTreeNode::CARDINALITY) {
      if (!value.empty()) {
        JSONBuilder::Add(*obj, "cardinality",
                         builder.SignedInteger(ParseCardinality(value)));
      }
      continue;
    }
    if (key == RenderTreeNode::ESTIMATED_CARDINALITY) {
      if (!value.empty()) {
        JSONBuilder::Add(*obj, "estimated_cardinality",
                         builder.SignedInteger(ParseCardinality(value)));
      }
      continue;
    }
    if (key == RenderTreeNode::TIMING) {
      double seconds = 0;
      fast_float::from_chars(value.data(), value.data() + value.size(),
                             seconds);
      JSONBuilder::Add(*obj, "timing", builder.Double(seconds));
      total_time += seconds;
      has_timing = true;
      continue;
    }
    if (value.empty()) {
      continue;
    }
    auto detail = builder.Object();
    JSONBuilder::Add(*detail, "key", builder.String(PrettifyKey(key)));
    auto values = builder.Array();
    std::vector<std::string_view> lines =
      absl::StrSplit(value, '\n', absl::SkipEmpty());
    if (lines.empty()) {
      lines.push_back(value);
    }
    for (auto line : lines) {
      JSONBuilder::Append(*values, builder.String(line));
    }
    JSONBuilder::Add(*detail, "values", values);
    JSONBuilder::Append(*details, detail);
  }
  JSONBuilder::Add(*obj, "details", details);

  auto children = builder.Array();
  for (auto& child_pos : node.child_positions) {
    JSONBuilder::Append(*children,
                        BuildNodeJSON(builder, tree, child_pos.x, child_pos.y,
                                      total_time, has_timing));
  }
  JSONBuilder::Add(*obj, "children", children);
  return obj;
}

void HTMLTreeRenderer::ToStreamInternal(RenderTree& root,
                                        BaseTreeRenderer& ss) {
  ArenaAllocator arena(Allocator::DefaultAllocator());
  JSONBuilder builder(arena);
  double total_time = 0;
  bool has_timing = false;
  auto root_node = BuildNodeJSON(builder, root, 0, 0, total_time, has_timing);

  auto doc = builder.Object();
  JSONBuilder::Add(*doc, "analyze", builder.Boolean(has_timing));
  JSONBuilder::Add(*doc, "total_time", builder.Double(total_time));
  if (has_query_metrics) {
    auto query = builder.Object();
    JSONBuilder::Add(*query, "real_time", builder.Double(query_real_time));
    JSONBuilder::Add(*query, "cpu_time", builder.Double(query_cpu_time));
    JSONBuilder::Add(*query, "bytes_read",
                     builder.UnsignedInteger(query_bytes_read));
    JSONBuilder::Add(*query, "bytes_written",
                     builder.UnsignedInteger(query_bytes_written));
    JSONBuilder::Add(*query, "sql", builder.String(query_sql));
    auto timings = builder.Array();
    for (auto& entry : query_timings) {
      auto t = builder.Object();
      JSONBuilder::Add(*t, "key", builder.String(entry.first));
      JSONBuilder::Add(*t, "seconds", builder.Double(entry.second));
      JSONBuilder::Append(*timings, t);
    }
    JSONBuilder::Add(*query, "timings", timings);
    JSONBuilder::Add(*doc, "query", query);
  }
  JSONBuilder::Add(*doc, "root", root_node);

  JSONStringWriter writer(JSONWriteFlags::ALLOW_INF_AND_NAN);
  writer.Value(*doc);
  auto json = writer.ToString();
  // escape angle brackets so the JSON cannot break out of the <script> tag it
  // is embedded in
  absl::StrReplaceAll({{"<", "\\u003c"}}, &json);
  absl::StrReplaceAll({{">", "\\u003e"}}, &json);

  ss << absl::StrReplaceAll(reinterpret_cast<const char*>(HTML_TEMPLATE),
                            {{"__PLAN_JSON__", json}});
}

static const EntityEscaper HTML_ESCAPER("&<>");

// Render the query SQL as highlighted HTML using the DuckDB tokenizer
// (keyword/constant/comment spans). Highlighting is done here, at generation
// time, so the viewer does not need its own SQL highlighter.
static std::string HighlightSQL(const std::string& sql) {
  if (sql.empty()) {
    return std::string();
  }
  std::vector<SimplifiedToken> tokens;
  try {
    tokens = Parser::Tokenize(sql);
  } catch (const irs::SqlError&) {
    // tokenization can throw on invalid SQL - fall back to escaped plain text
    return HTML_ESCAPER.Escaped(sql);
  }
  const std::string_view text = sql;
  std::string out;
  idx_t pos = 0;
  for (idx_t i = 0; i < tokens.size(); i++) {
    idx_t start = tokens[i].start;
    if (start > sql.size()) {
      break;
    }
    idx_t end = i + 1 == tokens.size() ? sql.size() : tokens[i + 1].start;
    if (end > sql.size()) {
      end = sql.size();
    }
    // emit any text before this token (e.g. leading whitespace) unhighlighted
    if (start > pos) {
      out += HTML_ESCAPER.Escaped(text.substr(pos, start - pos));
    }
    if (end <= start) {
      pos = start;
      continue;
    }
    const char* cls = nullptr;
    switch (tokens[i].type) {
      case SimplifiedTokenType::SIMPLIFIED_TOKEN_KEYWORD:
        cls = "sql-kw";
        break;
      case SimplifiedTokenType::SIMPLIFIED_TOKEN_NUMERIC_CONSTANT:
        cls = "sql-num";
        break;
      case SimplifiedTokenType::SIMPLIFIED_TOKEN_STRING_CONSTANT:
        cls = "sql-str";
        break;
      case SimplifiedTokenType::SIMPLIFIED_TOKEN_COMMENT:
        cls = "sql-comment";
        break;
      default:
        break;
    }
    if (cls) {
      absl::StrAppend(&out, "<span class=\"", cls, "\">",
                      HTML_ESCAPER.Escaped(text.substr(start, end - start)),
                      "</span>");
    } else {
      out += HTML_ESCAPER.Escaped(text.substr(start, end - start));
    }
    pos = end;
  }
  if (pos < sql.size()) {
    out += HTML_ESCAPER.Escaped(text.substr(pos));
  }
  return out;
}

void HTMLTreeRenderer::RenderProfiler(const QueryProfiler& profiler,
                                      BaseTreeRenderer& ss) {
  auto& qm = profiler.GetQueryMetrics();
  query_real_time = qm.GetStringMetricInSeconds("query.total_time");
  query_cpu_time = qm.GetStringMetricInSeconds("query.cpu_time");
  query_bytes_read = profiler.Counters().bytes_read;
  query_bytes_written = profiler.Counters().bytes_written;
  query_sql = HighlightSQL(FormatSQL(profiler.GetQuerySQL()));
  query_timings.clear();
  for (auto& entry : qm.GetMetricTimings()) {
    query_timings.emplace_back(entry.first,
                               static_cast<double>(entry.second) / 1e9);
  }
  has_query_metrics = true;
  profiler.RenderProfilingNodeTree(*this, ss);
}

std::string HTMLTreeRenderer::RenderProfilerDisabled() {
  return R"(<!DOCTYPE html>
<html lang="en"><head><meta charset="UTF-8"><title>DuckDB Query Profile</title></head>
<body style="font-family: sans-serif; padding: 2rem; color: #1c2127;">
  Query profiling is disabled. Use <code>PRAGMA enable_profiling;</code> to enable profiling.
</body></html>)";
}

}  // namespace duckdb
