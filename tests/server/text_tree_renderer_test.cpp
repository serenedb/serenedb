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
#include <string>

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

}  // namespace
}  // namespace sdb
