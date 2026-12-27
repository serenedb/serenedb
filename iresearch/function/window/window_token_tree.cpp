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

#include "iresearch/function/window/window_token_tree.hpp"

#include <numeric>
#include <span>

#include "iresearch/function/window/window_collection.hpp"
#include "iresearch/utils/containers/free_memory.hpp"

namespace duckdb {

WindowTokenTree::WindowTokenTree(ClientContext& client,
                                 const std::vector<BoundOrderByNode>& orders,
                                 std::vector<column_t> order_idx,
                                 const idx_t count, const bool unique,
                                 const bool counts_some_rows)
  : WindowMergeSortTree(client, orders, std::move(order_idx), count, unique,
                        counts_some_rows
                          ? std::numeric_limits<int32_t>::max()
                          : std::numeric_limits<uint32_t>::max()) {}

void WindowTokenTree::Allocate(const idx_t count) {
  WindowMergeSortTree::Allocate(count);
  deltas.resize(count);
  task_deltas.resize(Tasks());
}

void WindowTokenTree::BuildBlocks(const Blocks& blocks) {
  if (!blocks.begin) {
    // First block, so set up initial delta
    deltas[0] = 0;
  }

  WindowDeltaScanner(
    *sorted, blocks.begin, blocks.end, key_columns, key_columns.size(),
    [&](const idx_t row_idx, DataChunk& prev, DataChunk& curr,
        const idx_t ndistinct, SelectionVector& distinct,
        const SelectionVector& matching) {
      // Same as previous - token delta is 0
      const auto count = std::min<idx_t>(prev.size(), curr.size());
      const auto nmatch = count - ndistinct;
      for (idx_t j = 0; j < nmatch; ++j) {
        auto scan_idx = matching.get_index(j);
        deltas[scan_idx + row_idx] = 0;
      }

      // Different value - token delta is 1
      for (idx_t j = 0; j < ndistinct; ++j) {
        auto scan_idx = distinct.get_index(j);
        deltas[scan_idx + row_idx] = 1;
      }
      task_deltas[blocks.task] += ndistinct;
    });
}

void WindowTokenTree::FinishBlocks(const Blocks& blocks) {
  // Convert the deltas to tokens
  ResolveTree([&]<typename E>(MergeSortTree<E, E>& tree) {
    const auto tokens = tree.LowestLevel().data();
    auto token = static_cast<E>(std::accumulate(
      task_deltas.begin(), task_deltas.begin() + blocks.task, idx_t(0)));
    const auto* const counted = counted_rows.load(std::memory_order_relaxed);
    ScanColumn<E>(IndexColumn(), blocks,
                  [&](const idx_t row, std::span<const E> rows) {
                    const auto differs = deltas.data() + row;
                    for (idx_t i = 0; i < rows.size(); ++i) {
                      token += differs[i];
                      tokens[rows[i]] = token;
                    }
                    if (!counted) {
                      return;
                    }
                    for (const auto counted_row : rows) {
                      if (!counted->RowIsValid(counted_row)) {
                        tokens[counted_row] = ~tokens[counted_row];
                      }
                    }
                  });
  });
}

void WindowTokenTree::Finish() { irs::containers::FreeMemory(deltas); }

idx_t WindowTokenTree::Rank(const idx_t lower, const idx_t upper,
                            const idx_t row_idx) const {
  const auto* const counted = counted_rows.load(std::memory_order_relaxed);
  return ResolveTree([&]<typename E>(const MergeSortTree<E, E>& tree) {
    idx_t rank = 1;
    E needle = tree.LowestLevel()[row_idx];
    if (counted && !counted->RowIsValid(row_idx)) {
      needle = ~needle;
    }
    tree.AggregateLowerBound(
      lower, upper, needle,
      [&](idx_t level, const idx_t run_begin, const idx_t run_pos) {
        rank += run_pos - run_begin;
      });
    return rank;
  });
}

idx_t WindowTokenTree::PeerEnd(const idx_t lower, const idx_t upper,
                               const idx_t row_idx) const {
  return ResolveTree([&](const auto& tree) {
    // We return an index, not a relative position
    idx_t idx = lower;
    // Because tokens are dense, we can find the next peer by adding 1 to the
    // probed token value
    const auto needle = tree.LowestLevel()[row_idx] + 1;
    tree.AggregateLowerBound(
      lower, upper, needle,
      [&](idx_t level, const idx_t run_begin, const idx_t run_pos) {
        idx += run_pos - run_begin;
      });
    return idx;
  });
}

}  // namespace duckdb
