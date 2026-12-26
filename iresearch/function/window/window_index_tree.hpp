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

#pragma once

#include <span>

#include "iresearch/function/window/window_merge_sort_tree.hpp"

namespace duckdb {

class WindowIndexTree;

class WindowIndexTreeLocalState : public WindowMergeSortTreeLocalState {
 public:
  WindowIndexTreeLocalState(ExecutionContext& context,
                            WindowIndexTree& index_tree);

  //! Process sorted leaf data
  void BuildLeaves() override;

  //! The index tree we are building
  WindowIndexTree& index_tree;
};

class WindowIndexTree : public WindowMergeSortTree {
 public:
  WindowIndexTree(ClientContext& context,
                  std::span<const BoundOrderByNode> orders,
                  const std::vector<column_t>& sort_idx, const idx_t count);
  WindowIndexTree(ClientContext& context, const BoundOrderModifier& order_bys,
                  const std::vector<column_t>& sort_idx, const idx_t count);
  ~WindowIndexTree() override = default;

  std::unique_ptr<LocalSinkState> GetLocalState(
    ExecutionContext& context) override;

  //! Find the Nth index in the set of subframes
  //! Returns {nth index, 0} or {nth offset, overflow}
  std::pair<idx_t, idx_t> SelectNth(std::span<const FrameBounds> frames,
                                    idx_t n) const;
};

}  // namespace duckdb
