////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/sorting/row_sort.hpp"

#include "iresearch/common/enum_util.hpp"
#include "iresearch/common/sorting/sort_key_range.hpp"
#include "iresearch/common/types/row/tuple_data_layout.hpp"
#include "iresearch/common/vector/flat_vector.hpp"

#include <type_traits>

namespace duckdb {

namespace {

LogicalType RowSortKeyLogicalType(idx_t key_width) {
	return key_width <= sizeof(int64_t) ? LogicalType::BIGINT : LogicalType::BLOB;
}

SortKeyType RowSortKeyType(idx_t key_width) {
	return TupleDataLayout::GetSortKeyType(key_width, RowSortKeyLogicalType(key_width), true);
}

template <class OP>
auto RowSortDispatch(SortKeyType sort_key_type, OP &&op) {
	switch (sort_key_type) {
#define DUCKDB_SORT_KEY_CASE(SORT_KEY_TYPE)                                                                            \
	case SortKeyType::SORT_KEY_TYPE:                                                                                   \
		return op.template operator()<SortKeyType::SORT_KEY_TYPE>();
		DUCKDB_FOR_EACH_PAYLOAD_SORT_KEY_TYPE(DUCKDB_SORT_KEY_CASE)
#undef DUCKDB_SORT_KEY_CASE
	default:
		throw InternalException("RowSort for %s", EnumUtil::ToString(sort_key_type));
	}
}

idx_t RowSortKeySize(SortKeyType sort_key_type) {
	return RowSortDispatch(sort_key_type, []<SortKeyType TYPE>() -> idx_t { return sizeof(SortKey<TYPE>); });
}

template <SortKeyType SORT_KEY_TYPE>
void RowSortConstruct(const Vector &key, idx_t rows, idx_t first, data_ptr_t keys, ArenaAllocator &heap) {
	using SORT_KEY = SortKey<SORT_KEY_TYPE>;
	using T = std::conditional_t<SORT_KEY_TYPE == SortKeyType::PAYLOAD_FIXED_16, int64_t, string_t>;
	const auto values = FlatVector::GetData<T>(key);
	const auto sort_keys = reinterpret_cast<SORT_KEY *>(keys) + first;
	for (idx_t i = 0; i < rows; i++) {
		data_ptr_t heap_ptr = nullptr;
		if constexpr (!SORT_KEY::CONSTANT_SIZE) {
			if (values[i].GetSize() > SORT_KEY::INLINE_LENGTH) {
				heap_ptr = heap.Allocate(values[i].GetSize());
			}
		}
		sort_keys[i].Construct(values[i], heap_ptr);
		sort_keys[i].payload.u.pad = first + i;
	}
}

template <SortKeyType SORT_KEY_TYPE>
idx_t RowMergeRuns(const_data_ptr_t data, const vector<idx_t> &ends, vector<idx_t> &next, vector<idx_t> &losers,
                   idx_t &winner, std::span<sel_t> order) {
	using SORT_KEY = SortKey<SORT_KEY_TYPE>;
	const auto keys = reinterpret_cast<const SORT_KEY *>(data);
	const auto runs = ends.size();
	if (runs == 0) {
		return 0;
	}
	const auto before = [&](idx_t a, idx_t b) {
		const auto a_done = next[a] == ends[a];
		if (a_done || next[b] == ends[b]) {
			return !a_done;
		}
		const auto &a_key = keys[next[a]];
		const auto &b_key = keys[next[b]];
		if (a_key < b_key) {
			return true;
		}
		return !(b_key < a_key) && a < b;
	};
	if (next.empty()) {
		next.resize(runs);
		for (idx_t run = 1; run < runs; run++) {
			next[run] = ends[run - 1];
		}
		losers.resize(runs);
		const auto build = [&](this const auto &self, idx_t node) -> idx_t {
			if (node >= runs) {
				return node - runs;
			}
			const auto left = self(2 * node);
			const auto right = self(2 * node + 1);
			if (before(right, left)) {
				losers[node] = left;
				return right;
			}
			losers[node] = right;
			return left;
		};
		winner = build(1);
	}
	idx_t written = 0;
	while (written < order.size() && next[winner] != ends[winner]) {
		order[written++] = UnsafeNumericCast<sel_t>(keys[next[winner]++].payload.u.pad);
		auto current = winner;
		for (auto node = (runs + current) / 2; node != 0; node /= 2) {
			if (before(losers[node], current)) {
				std::swap(losers[node], current);
			}
		}
		winner = current;
	}
	return written;
}

} // namespace

idx_t RowSort::KeySize(idx_t key_width) {
	return RowSortKeySize(RowSortKeyType(key_width));
}

RowSort::RowSort(const vector<LogicalType> &types, vector<OrderModifiers> modifiers_p, idx_t capacity_p)
    : modifiers(std::move(modifiers_p)), sort_width(TupleDataLayout::GetSortKeyWidth(types)),
      key_type(RowSortKeyLogicalType(sort_width)),
      sort_key_type(TupleDataLayout::GetSortKeyType(sort_width, key_type, true)), capacity(capacity_p), count(0),
      keys(Allocator::DefaultAllocator().Allocate(capacity * RowSortKeySize(sort_key_type))),
      heap(Allocator::DefaultAllocator()) {
	D_ASSERT(!types.empty() && types.size() == modifiers.size());
}

void RowSort::Append(DataChunk &chunk) {
	const auto rows = chunk.size();
	D_ASSERT(count + rows <= capacity);
	Vector key(key_type, rows);
	CreateSortKeyHelpers::CreateSortKey(chunk, modifiers, key);
	RowSortDispatch(sort_key_type,
	                [&]<SortKeyType TYPE>() { RowSortConstruct<TYPE>(key, rows, count, keys.get(), heap); });
	count += rows;
}

void RowSort::Sort(std::span<sel_t> order) {
	D_ASSERT(order.size() == count && run_ends.empty());
	SortRun();
	const auto written = MergeRuns(order);
	D_ASSERT(written == count);
	(void)written;
}

void RowSort::SortRun() {
	D_ASSERT(run_next.empty());
	const auto begin = run_ends.empty() ? 0 : run_ends.back();
	if (begin == count) {
		return;
	}
	RowSortDispatch(sort_key_type, [&]<SortKeyType TYPE>() {
		const auto first = reinterpret_cast<SortKey<TYPE> *>(keys.get());
		SortKeyRange<SortKey<TYPE>>(first + begin, first + count, sort_width, false, {}, nullptr);
	});
	run_ends.push_back(count);
}

idx_t RowSort::MergeRuns(std::span<sel_t> order) {
	D_ASSERT(run_ends.empty() ? count == 0 : run_ends.back() == count);
	return RowSortDispatch(sort_key_type, [&]<SortKeyType TYPE>() {
		return RowMergeRuns<TYPE>(keys.get(), run_ends, run_next, losers, winner, order);
	});
}

} // namespace duckdb
