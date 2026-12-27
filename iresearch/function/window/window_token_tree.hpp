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

// Builds a merge sort tree that uses integer tokens for the comparison values
// instead of the sort keys.
class WindowTokenTree : public WindowMergeSortTree {
 public:
  WindowTokenTree(ClientContext& context,
                  std::span<const BoundOrderByNode> orders,
                  const std::vector<column_t>& order_idx, const idx_t count,
                  bool unique = false)
    : WindowMergeSortTree(context, orders, order_idx, count, unique) {}
  WindowTokenTree(ClientContext& context, const BoundOrderModifier& order_bys,
                  const std::vector<column_t>& order_idx, const idx_t count,
                  bool unique = false)
    : WindowTokenTree(context, order_bys.orders, order_idx, count, unique) {}

  std::unique_ptr<LocalSinkState> GetLocalState(
    ExecutionContext& context) override;

  //! Thread-safe post-sort cleanup
  void Finished() override;

  idx_t Token(const idx_t row_idx) const {
    return mst64 ? std::as_const(*mst64).LowestLevel()[row_idx]
                 : std::as_const(*mst32).LowestLevel()[row_idx];
  }

  //! Find the rank of the row within the range
  idx_t Rank(const idx_t lower, const idx_t upper, const idx_t row_idx) const;

  //! Find the next peer after the row and within the range
  idx_t PeerEnd(const idx_t lower, const idx_t upper,
                const idx_t row_idx) const;

  //! Peer boundaries.
  std::vector<uint8_t> deltas;

 protected:
  //! Find the starts of all the blocks
  idx_t MeasurePayloadBlocks() override;
};

}  // namespace duckdb
