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

#pragma once

#include <string_view>
#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/json/document.hpp"
#include "server/execution/explain/render_tree.hpp"
#include "server/execution/explain/tree_renderer/tree_renderer.hpp"

namespace duckdb {

class JSONTreeRenderer : public TreeRenderer {
 public:
  explicit JSONTreeRenderer() {}
  ~JSONTreeRenderer() override = default;

 public:
  void Render(const ProfilingNode& op, BaseTreeRenderer& ss) override;

  void ToStreamInternal(RenderTree& root, BaseTreeRenderer& ss) override;

  //! Profiler JSON output: the full query profile result tree (with query-level
  //! metrics)
  void RenderProfiler(const QueryProfiler& profiler,
                      BaseTreeRenderer& ss) override;
  std::string RenderProfilerDisabled() override {
    return R"({ "result": "disabled" })";
  }

  static void WriteLines(JSONStringWriter& writer, std::string_view text);
};

}  // namespace duckdb
