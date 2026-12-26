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

#include <absl/algorithm/container.h>

#include <span>
#include <utility>

#include "iresearch/function/window/window_collection.hpp"

namespace duckdb {

WindowIndexTree::WindowIndexTree(ClientContext& context,
                                 const std::vector<BoundOrderByNode>& orders,
                                 const std::vector<column_t>& sort_idx,
                                 const idx_t count)
  : WindowMergeSortTree(context, orders, sort_idx, count) {}

WindowIndexTree::WindowIndexTree(ClientContext& context,
                                 const BoundOrderModifier& order_bys,
                                 const std::vector<column_t>& sort_idx,
                                 const idx_t count)
  : WindowIndexTree(context, order_bys.orders, sort_idx, count) {}

std::unique_ptr<LocalSinkState> WindowIndexTree::GetLocalState(
  ExecutionContext& context) {
  return std::make_unique<WindowIndexTreeLocalState>(context, *this);
}

WindowIndexTreeLocalState::WindowIndexTreeLocalState(
  ExecutionContext& context, WindowIndexTree& index_tree)
  : WindowMergeSortTreeLocalState(context, index_tree),
    index_tree(index_tree) {}

void WindowIndexTreeLocalState::BuildLeaves() {
  auto& collection = *window_tree.sorted;
  if (!collection.Count()) {
    return;
  }

  const auto [block_begin, block_end] = LeafBlocks();

  // Scan the index column (the last one)
  std::vector<column_t> index_ids(1, window_tree.scan_cols.size() - 1);
  WindowCollectionChunkScanner scanner(collection, index_ids, block_begin);
  auto& payload_chunk = scanner.chunk;

  idx_t row_idx = scanner.Scanned();
  for (auto block_curr = block_begin; block_curr < block_end; ++block_curr) {
    if (!scanner.Scan()) {
      break;
    }
    const auto count = payload_chunk.size();
    if (count == 0) {
      break;
    }
    const auto& indices = payload_chunk.data[0];
    if (window_tree.mst32) {
      auto& sorted = window_tree.mst32->LowestLevel();
      auto data = FlatVector::GetData<int32_t>(indices);
      absl::c_copy(std::span{data, count}, sorted.data() + row_idx);
    } else {
      auto& sorted = window_tree.mst64->LowestLevel();
      auto data = FlatVector::GetData<int64_t>(indices);
      absl::c_copy(std::span{data, count}, sorted.data() + row_idx);
    }
    row_idx += count;
  }
}

std::pair<idx_t, idx_t> WindowIndexTree::SelectNth(const SubFrames& frames,
                                                   idx_t n) const {
  if (mst32) {
    const auto nth = mst32->SelectNth(frames, n);
    if (nth.second) {
      return nth;
    } else {
      return {mst32->NthElement(nth.first), 0};
    }
  } else {
    const auto nth = mst64->SelectNth(frames, n);
    if (nth.second) {
      return nth;
    } else {
      return {mst64->NthElement(nth.first), 0};
    }
  }
}

}  // namespace duckdb
