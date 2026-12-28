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

#include <span>

#include "server/function/window/window_merge_sort_tree.hpp"

namespace duckdb {

class WindowIndexTree final : public WindowMergeSortTree {
 public:
  using WindowMergeSortTree::WindowMergeSortTree;

  //! Find the Nth index in the set of subframes
  //! Returns {nth index, 0} or {nth offset, overflow}
  std::pair<idx_t, idx_t> SelectNth(std::span<const FrameBounds> frames,
                                    idx_t n) const;

 private:
  void BuildBlocks(const Blocks& blocks) final;
};

}  // namespace duckdb
