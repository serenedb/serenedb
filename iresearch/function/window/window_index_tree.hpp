//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/window/window_index_tree.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/function/window/window_merge_sort_tree.hpp"

namespace duckdb {

class WindowIndexTree final : public WindowMergeSortTree {
public:
	using WindowMergeSortTree::WindowMergeSortTree;

	//! Find the Nth index in the set of subframes
	//! Returns {nth index, 0} or {nth offset, overflow}
	std::pair<idx_t, idx_t> SelectNth(const SubFrames &frames, idx_t n) const;

private:
	void BuildBlocks(idx_t begin, idx_t end) final;
};

} // namespace duckdb
