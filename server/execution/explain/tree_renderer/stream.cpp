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

#include "server/execution/explain/tree_renderer/tree_renderer.hpp"

namespace duckdb {

void TreeRenderer::ToStream(RenderTree& root, BaseTreeRenderer& ss) {
  root.LeaveOut(parts);
  if (!UsesRawKeyNames()) {
    root.SanitizeKeyNames();
  }
  ToStreamInternal(root, ss);
  Finish();
}

}  // namespace duckdb
