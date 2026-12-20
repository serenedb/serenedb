#include "iresearch/function/window/window_token_tree.hpp"
#include "iresearch/function/window/window_collection.hpp"

#include <type_traits>

namespace duckdb {

void WindowTokenTree::Allocate(const idx_t count) {
	WindowMergeSortTree::Allocate(count);
	deltas.resize(count);
}

void WindowTokenTree::BuildBlocks(const idx_t block_begin, const idx_t block_end) {
	if (!block_begin) {
		// First block, so set up initial delta
		deltas[0] = 0;
	}

	WindowDeltaScanner(*sorted, block_begin, block_end, key_columns, key_columns.size(),
	                   [&](const idx_t row_idx, DataChunk &prev, DataChunk &curr, const idx_t ndistinct,
	                       SelectionVector &distinct, const SelectionVector &matching) {
		                   //	Same as previous - token delta is 0
		                   const auto count = MinValue<idx_t>(prev.size(), curr.size());
		                   const auto nmatch = count - ndistinct;
		                   for (idx_t j = 0; j < nmatch; ++j) {
			                   auto scan_idx = matching.get_index(j);
			                   deltas[scan_idx + row_idx] = 0;
		                   }

		                   //	Different value - token delta is 1
		                   for (idx_t j = 0; j < ndistinct; ++j) {
			                   auto scan_idx = distinct.get_index(j);
			                   deltas[scan_idx + row_idx] = 1;
		                   }
	                   });
}

void WindowTokenTree::Finish() {
	//	Convert the deltas to tokens
	ResolveTree([&]<typename E>(MergeSortTree<E, E> &tree) {
		const auto tokens = tree.LowestLevel().data();
		auto differs = deltas.data();
		WindowCollectionChunkScanner scanner(*sorted, {IndexColumn()}, 0);
		E token = 0;
		while (scanner.Scan()) {
			const auto rows = FlatVector::GetData<std::make_signed_t<E>>(scanner.chunk.data[0]);
			const auto count = scanner.chunk.size();
			for (idx_t i = 0; i < count; ++i) {
				token += differs[i];
				tokens[rows[i]] = token;
			}
			differs += count;
		}
	});
	deltas = irs::ScratchVector<uint8_t> {};
}

idx_t WindowTokenTree::Rank(const idx_t lower, const idx_t upper, const idx_t row_idx) const {
	return ResolveTree([&](const auto &tree) {
		idx_t rank = 1;
		const auto needle = tree.LowestLevel()[row_idx];
		tree.AggregateLowerBound(lower, upper, needle, [&](idx_t level, const idx_t run_begin, const idx_t run_pos) {
			rank += run_pos - run_begin;
		});
		return rank;
	});
}

idx_t WindowTokenTree::PeerEnd(const idx_t lower, const idx_t upper, const idx_t row_idx) const {
	return ResolveTree([&](const auto &tree) {
		// We return an index, not a relative position
		idx_t idx = lower;
		// Because tokens are dense, we can find the next peer by adding 1 to the probed token value
		const auto needle = tree.LowestLevel()[row_idx] + 1;
		tree.AggregateLowerBound(lower, upper, needle, [&](idx_t level, const idx_t run_begin, const idx_t run_pos) {
			idx += run_pos - run_begin;
		});
		return idx;
	});
}

} // namespace duckdb
