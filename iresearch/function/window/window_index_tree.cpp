#include "iresearch/function/window/window_index_tree.hpp"

#include <type_traits>
#include <utility>

namespace duckdb {

void WindowIndexTree::BuildBlocks(const idx_t begin, const idx_t end) {
	ResolveTree([&]<typename E>(MergeSortTree<E, E> &tree) {
		CopyColumn<std::make_signed_t<E>>(IndexColumn(), begin, end, tree.LowestLevel().data());
	});
}

std::pair<idx_t, idx_t> WindowIndexTree::SelectNth(const SubFrames &frames, idx_t n) const {
	return ResolveTree([&](const auto &tree) -> std::pair<idx_t, idx_t> {
		const auto nth = tree.SelectNth(frames, n);
		if (nth.second) {
			return nth;
		}
		return {tree.NthElement(nth.first), 0};
	});
}

} // namespace duckdb
