//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/window/window_token_tree.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/function/window/window_merge_sort_tree.hpp"
#include "iresearch/utils/default_init_allocator.hpp"

namespace duckdb {

// Builds a merge sort tree that uses integer tokens for the comparison values instead of the sort keys.
class WindowTokenTree final : public WindowMergeSortTree {
public:
	using WindowMergeSortTree::WindowMergeSortTree;

	idx_t Token(const idx_t row_idx) const {
		return ResolveTree([&](const auto &tree) -> idx_t { return tree.LowestLevel()[row_idx]; });
	}

	//! Find the rank of the row within the range
	idx_t Rank(const idx_t lower, const idx_t upper, const idx_t row_idx) const;

	//! Find the next peer after the row and within the range
	idx_t PeerEnd(const idx_t lower, const idx_t upper, const idx_t row_idx) const;

private:
	void Allocate(idx_t count) final;
	void BuildBlocks(const Blocks &blocks) final;
	void FinishBlocks(const Blocks &blocks) final;
	void Finish() final;

	//! Peer boundaries.
	irs::ScratchVector<uint8_t> deltas;
	std::vector<idx_t> task_deltas;
};

} // namespace duckdb
