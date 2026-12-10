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
#include "iresearch/common/vector/flat_vector.hpp"
#include "ska_sort.hpp"
#include "vergesort.h"

namespace duckdb {

namespace {

template <class SORT_KEY>
struct RowSortExtractKey {
	using result_type = uint64_t;

	const result_type &operator()(const SORT_KEY &key) const {
		return key.part0;
	}

	bool ByteIsSkippable(const idx_t &) const {
		return false;
	}

	bool Interrupted() const {
		return false;
	}

	bool requires_next_sort;
	idx_t ska_sort_width;
};

template <SortKeyType SORT_KEY_TYPE, class T>
void RowSortConstruct(const Vector &key, idx_t rows, idx_t first, data_ptr_t keys, ArenaAllocator &heap) {
	using SORT_KEY = SortKey<SORT_KEY_TYPE>;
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
void RowSortRange(data_ptr_t keys, idx_t begin, idx_t end, idx_t sort_width) {
	using SORT_KEY = SortKey<SORT_KEY_TYPE>;
	const auto first = reinterpret_cast<SORT_KEY *>(keys) + begin;
	const auto last = reinterpret_cast<SORT_KEY *>(keys) + end;
	const RowSortExtractKey<SORT_KEY> extract_key {
	    .requires_next_sort = !SORT_KEY::CONSTANT_SIZE || SORT_KEY::INLINE_LENGTH != sizeof(uint64_t),
	    .ska_sort_width = MinValue<idx_t>(sort_width, sizeof(uint64_t)),
	};
	duckdb_vergesort::vergesort(first, last, std::less<SORT_KEY>(),
	                            [&extract_key](SORT_KEY *fallback_begin, SORT_KEY *fallback_end) {
		                            duckdb_ska_sort::ska_sort(fallback_begin, fallback_end, extract_key);
	                            });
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

template <class OP>
void RowSortDispatch(SortKeyType sort_key_type, OP &&op) {
	switch (sort_key_type) {
	case SortKeyType::PAYLOAD_FIXED_16:
		return op.template operator()<SortKeyType::PAYLOAD_FIXED_16>();
	case SortKeyType::PAYLOAD_FIXED_24:
		return op.template operator()<SortKeyType::PAYLOAD_FIXED_24>();
	case SortKeyType::PAYLOAD_FIXED_32:
		return op.template operator()<SortKeyType::PAYLOAD_FIXED_32>();
	case SortKeyType::PAYLOAD_VARIABLE_32:
		return op.template operator()<SortKeyType::PAYLOAD_VARIABLE_32>();
	default:
		throw InternalException("RowSort for %s", EnumUtil::ToString(sort_key_type));
	}
}

SortKeyType RowSortKeyType(idx_t key_width) {
	if (key_width <= SortKey<SortKeyType::PAYLOAD_FIXED_16>::INLINE_LENGTH) {
		return SortKeyType::PAYLOAD_FIXED_16;
	}
	if (key_width <= SortKey<SortKeyType::PAYLOAD_FIXED_24>::INLINE_LENGTH) {
		return SortKeyType::PAYLOAD_FIXED_24;
	}
	if (key_width <= SortKey<SortKeyType::PAYLOAD_FIXED_32>::INLINE_LENGTH) {
		return SortKeyType::PAYLOAD_FIXED_32;
	}
	return SortKeyType::PAYLOAD_VARIABLE_32;
}

} // namespace

idx_t RowSort::KeyWidth(const LogicalType &type) {
	const auto physical_type = type.InternalType();
	if (!TypeIsConstantSize(physical_type)) {
		return DConstants::INVALID_INDEX;
	}
	return 1 + GetTypeIdSize(physical_type);
}

idx_t RowSort::KeySize(idx_t key_width) {
	switch (RowSortKeyType(key_width)) {
	case SortKeyType::PAYLOAD_FIXED_16:
		return sizeof(SortKey<SortKeyType::PAYLOAD_FIXED_16>);
	case SortKeyType::PAYLOAD_FIXED_24:
		return sizeof(SortKey<SortKeyType::PAYLOAD_FIXED_24>);
	case SortKeyType::PAYLOAD_FIXED_32:
		return sizeof(SortKey<SortKeyType::PAYLOAD_FIXED_32>);
	default:
		return sizeof(SortKey<SortKeyType::PAYLOAD_VARIABLE_32>);
	}
}

RowSort::RowSort(const vector<LogicalType> &types, vector<OrderModifiers> modifiers_p, idx_t capacity_p)
    : modifiers(std::move(modifiers_p)), sort_width(0), capacity(capacity_p), count(0),
      heap(Allocator::DefaultAllocator()) {
	D_ASSERT(!types.empty() && types.size() == modifiers.size());
	for (const auto &type : types) {
		const auto width = KeyWidth(type);
		if (width == DConstants::INVALID_INDEX) {
			sort_width = DConstants::INVALID_INDEX;
			break;
		}
		sort_width += width;
	}
	key_type = sort_width <= sizeof(int64_t) ? LogicalType::BIGINT : LogicalType::BLOB;
	sort_key_type = RowSortKeyType(sort_width);
	keys = Allocator::DefaultAllocator().Allocate(capacity * KeySize(sort_width));
}

void RowSort::Append(DataChunk &chunk) {
	const auto rows = chunk.size();
	D_ASSERT(count + rows <= capacity);
	Vector key(key_type, rows);
	CreateSortKeyHelpers::CreateSortKey(chunk, modifiers, key);
	switch (sort_key_type) {
	case SortKeyType::PAYLOAD_FIXED_16:
		RowSortConstruct<SortKeyType::PAYLOAD_FIXED_16, int64_t>(key, rows, count, keys.get(), heap);
		break;
	case SortKeyType::PAYLOAD_FIXED_24:
		RowSortConstruct<SortKeyType::PAYLOAD_FIXED_24, string_t>(key, rows, count, keys.get(), heap);
		break;
	case SortKeyType::PAYLOAD_FIXED_32:
		RowSortConstruct<SortKeyType::PAYLOAD_FIXED_32, string_t>(key, rows, count, keys.get(), heap);
		break;
	case SortKeyType::PAYLOAD_VARIABLE_32:
		RowSortConstruct<SortKeyType::PAYLOAD_VARIABLE_32, string_t>(key, rows, count, keys.get(), heap);
		break;
	default:
		throw InternalException("RowSort::Append for %s", EnumUtil::ToString(sort_key_type));
	}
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
	RowSortDispatch(sort_key_type,
	                [&]<SortKeyType TYPE>() { RowSortRange<TYPE>(keys.get(), begin, count, sort_width); });
	run_ends.push_back(count);
}

idx_t RowSort::MergeRuns(std::span<sel_t> order) {
	D_ASSERT(run_ends.empty() ? count == 0 : run_ends.back() == count);
	idx_t written = 0;
	RowSortDispatch(sort_key_type, [&]<SortKeyType TYPE>() {
		written = RowMergeRuns<TYPE>(keys.get(), run_ends, run_next, losers, winner, order);
	});
	return written;
}

} // namespace duckdb
