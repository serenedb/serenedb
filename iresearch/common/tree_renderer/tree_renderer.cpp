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

#include "iresearch/common/tree_renderer.hpp"

namespace duckdb {

void TreeRenderer::ToStream(RenderTree& root, BaseTreeRenderer& ss) {
  if (!UsesRawKeyNames()) {
    root.SanitizeKeyNames();
  }
  ToStreamInternal(root, ss);
  Finish();
}

}  // namespace duckdb
