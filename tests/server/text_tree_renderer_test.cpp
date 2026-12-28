////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <gtest/gtest.h>

#include <iresearch/common/tree_renderer/base_tree_renderer.hpp>
#include <iresearch/common/tree_renderer/text_tree_renderer.hpp>
#include <iresearch/main/profiler/profiling_node.hpp>
#include <memory>
#include <string>
#include <utility>

namespace sdb {
namespace {

std::string RenderOperator(double seconds) {
  duckdb::ProfilingNode node;
  auto& metrics = node.GetOperatorMetrics();
  metrics.name = "SLOW_OPERATOR";
  metrics.time = seconds;
  duckdb::StringTreeRenderer out;
  duckdb::TextTreeRenderer{}.Render(node, out);
  return out.str();
}

TEST(TextTreeRendererTest, OperatorTimesBelowTenMillisecondsKeepTheirValue) {
  EXPECT_EQ(RenderOperator(0.0035), R"(╭─ SLOW_OPERATOR ─╮
│ 0 rows    3.5ms │
╰─────────────────╯
)");
  EXPECT_EQ(RenderOperator(0.000042), R"(╭─ SLOW_OPERATOR ─╮
│ 0 rows     42µs │
╰─────────────────╯
)");
}

std::unique_ptr<duckdb::ProfilingNode> MakeOperator(
  std::string name, double seconds, duckdb::idx_t rows,
  std::unique_ptr<duckdb::ProfilingNode> child = nullptr) {
  auto node = std::make_unique<duckdb::ProfilingNode>();
  auto& metrics = node->GetOperatorMetrics();
  metrics.name = std::move(name);
  metrics.time = seconds;
  metrics.elements_returned = rows;
  if (child) {
    node->AddChild(std::move(child));
  }
  return node;
}

TEST(TextTreeRendererTest, CheapOperatorsInARowShareOneBox) {
  const auto plan = MakeOperator(
    "HASH_GROUP_BY", 1, 3,
    MakeOperator("FILTER", 0.001, 1000,
                 MakeOperator("PROJECTION", 0.002, 1000,
                              MakeOperator("TABLE_SCAN", 1, 1000))));
  duckdb::StringTreeRenderer out;
  duckdb::TextTreeRenderer{{.expand_all = false}}.Render(*plan, out);
  EXPECT_TRUE(out.hidden_content);
  EXPECT_EQ(out.str(), R"(╭─ HASH_GROUP_BY ─────────────────╮
│ 3 rows                    1.00s │
╰────────────────┒┎───────────────╯
╭────────────────┚┖───────────────╮
│ FILTER       1,000 rows · 1.0ms │
│ PROJECTION   1,000 rows · 2.0ms │
╰────────────────┒┎───────────────╯
╭─ TABLE_SCAN ───┚┖───────────────╮
│ 1,000 rows                1.00s │
╰─────────────────────────────────╯
)");
}

std::string RenderJoinOf(duckdb::idx_t child_rows) {
  const auto plan = MakeOperator("HASH_JOIN", 0, 1000);
  for (const auto* name : {"ONE", "TWO", "THREE"}) {
    plan->AddChild(MakeOperator(name, 0, child_rows));
  }
  duckdb::StringTreeRenderer out;
  duckdb::TextTreeRenderer{}.Render(*plan, out);
  return out.str();
}

TEST(TextTreeRendererTest, BranchesOfAJoinAreDrawnByTheRowsTheyCarry) {
  EXPECT_EQ(RenderJoinOf(100),
            R"(╭─ HASH_JOIN ──────╮
│ 1,000 rows   0µs │
╰─────────┬────────╯
          ├────────────────────┬───────────────────╮
╭─ ONE ───┴────────╮  ╭─ TWO ──┴───────╮  ╭─ THREE ┴───────╮
│ 100 rows     0µs │  │ 100 rows   0µs │  │ 100 rows   0µs │
╰──────────────────╯  ╰────────────────╯  ╰────────────────╯
)");
  EXPECT_EQ(RenderJoinOf(400),
            R"(╭─ HASH_JOIN ──────╮
│ 1,000 rows   0µs │
╰─────────┬────────╯
          ┟────────────────────┰───────────────────┒
╭─ ONE ───┸────────╮  ╭─ TWO ──┸───────╮  ╭─ THREE ┸───────╮
│ 400 rows     0µs │  │ 400 rows   0µs │  │ 400 rows   0µs │
╰──────────────────╯  ╰────────────────╯  ╰────────────────╯
)");
  EXPECT_EQ(RenderJoinOf(900),
            R"(╭─ HASH_JOIN ──────╮
│ 1,000 rows   0µs │
╰─────────┰┰───────╯
          ┃┠───────────────────┒┎──────────────────┰┒
╭─ ONE ───┚┖───────╮  ╭─ TWO ──┚┖──────╮  ╭─ THREE ┚┖──────╮
│ 900 rows     0µs │  │ 900 rows   0µs │  │ 900 rows   0µs │
╰──────────────────╯  ╰────────────────╯  ╰────────────────╯
)");
}

}  // namespace
}  // namespace sdb
