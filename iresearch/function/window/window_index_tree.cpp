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

#include "iresearch/function/window/window_index_tree.hpp"

#include <utility>

namespace duckdb {

void WindowIndexTree::BuildBlocks(const Blocks& blocks) {
  ResolveTree([&]<typename E>(MergeSortTree<E, E>& tree) {
    CopyColumn<E>(IndexColumn(), blocks, tree.LowestLevel().data());
  });
}

std::pair<idx_t, idx_t> WindowIndexTree::SelectNth(const SubFrames& frames,
                                                   idx_t n) const {
  return ResolveTree([&](const auto& tree) -> std::pair<idx_t, idx_t> {
    const auto nth = tree.SelectNth(frames, n);
    if (nth.second) {
      return nth;
    }
    return {tree.NthElement(nth.first), 0};
  });
}

}  // namespace duckdb
