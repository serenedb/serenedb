//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/aggregate/group_sort_keys.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/bswap.hpp"
#include "iresearch/common/sorting/sort_key_boundary.hpp"
#include "iresearch/common/types/string_heap.hpp"
#include "iresearch/common/types/vector_cache.hpp"
#include "iresearch/common/vector/vector_iterator.hpp"
#include "iresearch/function/create_sort_key.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/ordering/key_plan.hpp"
#include "iresearch/utils/ordering/radix_sort.hpp"
#include "iresearch/utils/ordering/select.hpp"
#include "iresearch/utils/ordering/sort_keys.hpp"
#include "iresearch/utils/ordering/top_k.hpp"

#include <absl/algorithm/container.h>
#include <absl/hash/hash.h>

#include <algorithm>
#include <span>
#include <type_traits>
#include <utility>

namespace duckdb {

template <idx_t WORDS>
struct FixedGroupSortKey : irs::ordering::InlineWords<WORDS> {
	static constexpr bool IS_TEXT = false;

	template <typename H>
	friend H AbslHashValue(H state, const FixedGroupSortKey &key) {
		return H::combine_contiguous(std::move(state), key.words, WORDS);
	}
};

struct StringGroupSortKey {
	static constexpr bool IS_TEXT = true;

	bool operator<(const StringGroupSortKey &other) const {
		return key < other.key;
	}

	bool operator==(const StringGroupSortKey &other) const {
		return key == other.key;
	}

	template <typename H>
	friend H AbslHashValue(H state, const StringGroupSortKey &key) {
		return H::combine(std::move(state), key.key.AsView());
	}

	string_t key;
};

template <typename KEY>
struct GroupSortRowKey : KEY {
	data_ptr_t GetPayload() const {
		return row;
	}

	void SetPayload(data_ptr_t payload) {
		row = payload;
	}

	data_ptr_t row;
};

template <idx_t WORDS, bool HAS_ROW>
class FixedGroupSortKeys {
public:
	using Key = std::conditional_t<HAS_ROW, GroupSortRowKey<FixedGroupSortKey<WORDS>>, FixedGroupSortKey<WORDS>>;

	FixedGroupSortKeys(Allocator &, idx_t width_p)
	    : width(width_p), targets(std::make_unique_for_overwrite<data_ptr_t[]>(STANDARD_VECTOR_SIZE)) {
	}

	void Encode(DataChunk &groups, const std::vector<OrderModifiers> &order, Key *keys) {
		const auto count = groups.size();
		for (idx_t i = 0; i < count; i++) {
			keys[i] = Key();
			targets[i] = data_ptr_cast(keys[i].words);
		}
		CreateSortKeyHelpers::CreateSortKey(groups, order, targets.get(), offsets);
		for (idx_t i = 0; i < count; i++) {
			SwapBytes(keys[i]);
		}
	}

	const Key &Keep(const Key &key) {
		return key;
	}

	string_t Bytes(const Key &key) {
		auto swapped = key;
		SwapBytes(swapped);
		memcpy(bytes, swapped.words, sizeof(bytes));
		return string_t(const_char_ptr_cast(bytes), UnsafeNumericCast<uint32_t>(width));
	}

	Key FromBytes(string_t key_bytes) const {
		Key key = Key();
		memcpy(key.words, key_bytes.GetData(), MinValue<idx_t>(key_bytes.GetSize(), sizeof(key.words)));
		SwapBytes(key);
		return key;
	}

	template <typename VISIT_KEYS>
	void Compact(VISIT_KEYS &&) {
	}

private:
	static void SwapBytes(Key &key) {
		for (auto &word : key.words) {
			word = BSwapIfLE(word);
		}
	}

	const idx_t width;
	std::unique_ptr<data_ptr_t[]> targets;
	std::vector<idx_t> offsets;
	data_t bytes[WORDS * sizeof(uint64_t)];
};

template <bool HAS_ROW>
class StringGroupSortKeys {
public:
	using Key = std::conditional_t<HAS_ROW, GroupSortRowKey<StringGroupSortKey>, StringGroupSortKey>;

	StringGroupSortKeys(Allocator &allocator_p, idx_t)
	    : allocator(allocator_p), cache(allocator, LogicalType::BLOB), encoded(cache), heap(allocator) {
	}

	void Encode(DataChunk &groups, const std::vector<OrderModifiers> &order, Key *keys) {
		encoded.ResetFromCache(cache);
		CreateSortKeyHelpers::CreateSortKey(groups, order, encoded);
		idx_t i = 0;
		for (auto entry : encoded.Values<string_t>()) {
			keys[i] = Key();
			keys[i++].key = entry.GetValueUnsafe();
		}
	}

	Key Keep(const Key &key) {
		auto kept = key;
		kept.key = heap.AddBlob(key.key);
		return kept;
	}

	string_t Bytes(const Key &key) {
		return key.key;
	}

	Key FromBytes(string_t key_bytes) const {
		auto key = Key();
		key.key = key_bytes;
		return key;
	}

	template <typename VISIT_KEYS>
	void Compact(VISIT_KEYS &&visit_keys) {
		StringHeap kept(allocator);
		visit_keys([&](Key &key) { key.key = kept.AddBlob(key.key); });
		heap.Destroy();
		heap.Move(kept);
	}

private:
	Allocator &allocator;
	VectorCache cache;
	Vector encoded;
	StringHeap heap;
};

template <uint32_t MOST_WORDS>
struct SortKeyWords : irs::ByteKeys<MOST_WORDS + 1> {
	static constexpr uint32_t TEXT = 0;

	static constexpr uint32_t Of(const idx_t width) noexcept {
		return width <= MOST_WORDS * sizeof(uint64_t)
		           ? static_cast<uint32_t>((width + sizeof(uint64_t) - 1) / sizeof(uint64_t))
		           : TEXT;
	}
};

template <template <typename> typename IMPL, typename BASE, bool HAS_ROW, uint32_t MOST_WORDS, typename... ARGS>
std::unique_ptr<BASE> CreateForSortKeyWidth(const idx_t width, ARGS &&... args) {
	using Axis = SortKeyWords<MOST_WORDS>;
	return irs::Resolve<Axis>(width, [&]<uint32_t WORDS> -> std::unique_ptr<BASE> {
		if constexpr (WORDS == Axis::TEXT) {
			return std::make_unique<IMPL<StringGroupSortKeys<HAS_ROW>>>(std::forward<ARGS>(args)...);
		} else {
			return std::make_unique<IMPL<FixedGroupSortKeys<WORDS, HAS_ROW>>>(std::forward<ARGS>(args)...);
		}
	});
}

template <typename KEY>
class GroupSortKeySlots {
public:
	using Keys = irs::ScratchVector<KEY>;

	struct Source {
		idx_t word = 0;
		bool behind_validity = false;
	};

	GroupSortKeySlots(const Keys &keys_p, const std::vector<OrderModifiers> &order)
	    : keys(&keys_p), null_order(order[0].null_type) {
	}

	static std::vector<irs::ordering::KeyPart<Source>> Parts(const std::vector<OrderModifiers> &order) {
		std::vector<irs::ordering::KeyPart<Source>> parts;
		if constexpr (KEY::IS_TEXT) {
			parts.push_back({.source = {}, .is_text = true});
		} else {
			constexpr irs::ordering::WordRange ANY {0, ~uint64_t(0), ~uint64_t(0)};
			constexpr auto VALIDITY = uint64_t(1) << 56;
			constexpr irs::ordering::WordRange FIRST {VALIDITY, 3 * VALIDITY - 1, 4 * VALIDITY - 1};
			if (Words() > 1 && order.size() == 1) {
				parts.push_back({.source = {.behind_validity = true}, .range = ANY});
			}
			for (idx_t word = 0; word < Words(); word++) {
				parts.push_back({.source = {word}, .range = word == 0 ? FIRST : ANY});
			}
		}
		return parts;
	}

	template <typename USE>
	void With(const Source &source, USE &&use) const {
		if constexpr (!KEY::IS_TEXT) {
			if constexpr (Words() > 1) {
				if (source.behind_validity) {
					const data_t first_byte = 1;
					const uint64_t null_byte = CreateSortKeyHelpers::IsNullSortKey(&first_byte, null_order) ? 1 : 2;
					const uint64_t null_word = null_order == OrderByNullType::NULLS_FIRST ? 0 : ~uint64_t(0);
					use([data = keys->data(), null_byte, null_word](uint64_t slot) {
						const auto &words = data[slot].words;
						const auto value = words[0] << 8 | words[1] >> 56;
						return words[0] >> 56 == null_byte ? null_word : value;
					});
					return;
				}
			}
			use([data = keys->data(), word = source.word](uint64_t slot) { return data[slot].words[word]; });
		}
	}

	const string_t *Text(const Source &, uint64_t slot) const {
		if constexpr (KEY::IS_TEXT) {
			return &(*keys)[slot].key;
		} else {
			return nullptr;
		}
	}

private:
	static constexpr idx_t Words() {
		return std::extent_v<decltype(KEY::words)>;
	}

	const Keys *keys;
	OrderByNullType null_order;
};

template <typename CODEC>
class GroupSortKeyBuffer {
public:
	using Key = typename CODEC::Key;
	using WordRow = irs::ordering::WordRow;

	GroupSortKeyBuffer(Allocator &allocator, idx_t width, idx_t limit_p, const std::vector<OrderModifiers> &order)
	    : codec(allocator, width), encoded(STANDARD_VECTOR_SIZE), limit(limit_p),
	      encoded_plan(Slots(encoded, order), Slots::Parts(order)), plan(Slots(slots, order), Slots::Parts(order)),
	      smallest(limit, plan.SortKeys()), kept(0, SlotHash {&slots}, SlotEqual {&slots}) {
	}

	Key *Encode(DataChunk &groups, const std::vector<OrderModifiers> &order) {
		codec.Encode(groups, order, encoded.data());
		return encoded.data();
	}

	idx_t MarkSmallest(const idx_t count, uint64_t *marked) {
		WordRow *const starts = irs::RoomFor(batch, count);
		uint32_t *const ends = irs::RoomFor(run_ends, count);
		idx_t runs = 0;
		for (idx_t begin = 0; begin < count;) {
			auto end = begin + 1;
			while (end < count && encoded[end] == encoded[begin]) {
				end++;
			}
			starts[runs++].row = begin;
			ends[begin] = UnsafeNumericCast<uint32_t>(end);
			begin = end;
		}
		if (runs <= limit) {
			return count;
		}
		const auto sort_keys = encoded_plan.SortKeys();
		sort_keys.Load(starts, runs, 0);
		WordRow *const sorting = irs::RoomFor(spare, runs);
		idx_t rows = 0;
		idx_t distinct = 0;
		idx_t sorted = 0;
		for (auto window = limit + 1;; window *= 2) {
			const auto last = MinValue<idx_t>(window, runs);
			const auto size = last - sorted;
			const auto next = starts + sorted;
			irs::ordering::SelectRows(next, runs - sorted, size - 1, sort_keys);
			const auto *const in_order = irs::ordering::RadixSort(next, sorting, size, sort_keys);
			if (in_order != next) {
				std::copy_n(in_order, size, next);
			}
			for (; sorted < last; sorted++) {
				const auto begin = starts[sorted].row;
				if ((sorted == 0 || !(encoded[starts[sorted - 1].row] == encoded[begin])) && ++distinct > limit) {
					return rows;
				}
				for (auto row = begin; row < ends[begin]; row++) {
					marked[row / 64] |= uint64_t(1) << (row % 64);
				}
				rows += ends[begin] - begin;
			}
			if (last == runs) {
				return count;
			}
		}
	}

	bool Add(const Key *added, idx_t count) {
		WordRow *const taken = irs::RoomFor(batch, count);
		idx_t size = 0;
		const auto full = smallest.Full();
		const auto largest = full ? LimitKey() : Key();
		for (idx_t i = 0; i < count; i++) {
			if ((full && !(added[i] < largest)) || (may_repeat && kept.contains(added[i]))) {
				continue;
			}
			const auto slot = TakeSlot();
			slots[slot] = codec.Keep(added[i]);
			if (may_repeat) {
				kept.insert(slot);
			}
			taken[size++].row = slot;
		}
		if (size == 0) {
			return false;
		}
		plan.SortKeys().Load(taken, size, 0);
		const auto lowered = smallest.Add(std::span {taken, size}, [&](uint64_t slot) {
			if (may_repeat) {
				kept.erase(UnsafeNumericCast<uint32_t>(slot));
			}
			free_slots.push_back(UnsafeNumericCast<uint32_t>(slot));
		});
		added_keys += size;
		if (added_keys >= MaxValue<idx_t>(2 * smallest.Size(), MINIMUM_COMPACTION_BATCH)) {
			codec.Compact([&](auto &&visit) { VisitKeys(visit); });
			added_keys = 0;
		}
		return lowered;
	}

	void MayRepeat() {
		if (std::exchange(may_repeat, true)) {
			return;
		}
		smallest.VisitRows([&](uint64_t slot) { kept.insert(UnsafeNumericCast<uint32_t>(slot)); });
	}

	template <typename VISIT>
	void VisitKeys(VISIT &&visit) {
		smallest.VisitRows([&](uint64_t slot) { visit(slots[slot]); });
	}

	idx_t Size() const {
		return smallest.Size();
	}
	bool Full() const {
		return smallest.Full();
	}
	idx_t Limit() const {
		return limit;
	}
	const Key &LimitKey() const {
		return slots[smallest.Worst().row];
	}
	string_t LimitBytes() {
		return codec.Bytes(LimitKey());
	}

	std::vector<Key> Finish(const SortKeyBoundary &boundary) {
		std::vector<Key> sorted;
		sorted.reserve(smallest.Size());
		for (auto &row : smallest.TakeSorted()) {
			sorted.push_back(slots[row.row]);
		}
		std::string boundary_bytes;
		if (boundary.Get(boundary_bytes)) {
			const auto last = codec.FromBytes(string_t(boundary_bytes));
			sorted.erase(absl::c_upper_bound(sorted, last), sorted.end());
		}
		return sorted;
	}

	void Reset() {
		smallest.Clear();
		kept.clear();
		slots.clear();
		free_slots.clear();
		codec.Compact([](auto &&) {});
		added_keys = 0;
	}

	string_t Bytes(const Key &key) {
		return codec.Bytes(key);
	}

	void Adopt(std::vector<Key> &keys) {
		codec.Compact([&](auto &&visit) { absl::c_for_each(keys, visit); });
	}

private:
	using Slots = GroupSortKeySlots<Key>;
	using Plan = irs::ordering::KeyPlan<Slots>;

	static constexpr idx_t MINIMUM_COMPACTION_BATCH = 4096;

	struct SlotHash {
		using is_transparent = void;

		size_t operator()(uint32_t slot) const {
			return (*this)((*slots)[slot]);
		}
		size_t operator()(const Key &key) const {
			return absl::HashOf(key);
		}

		const typename Slots::Keys *slots;
	};

	struct SlotEqual {
		using is_transparent = void;

		bool operator()(uint32_t lhs, uint32_t rhs) const {
			return lhs == rhs;
		}
		bool operator()(uint32_t slot, const Key &key) const {
			return (*slots)[slot] == key;
		}
		bool operator()(const Key &key, uint32_t slot) const {
			return (*slots)[slot] == key;
		}

		const typename Slots::Keys *slots;
	};

	uint32_t TakeSlot() {
		if (free_slots.empty()) {
			slots.emplace_back();
			return UnsafeNumericCast<uint32_t>(slots.size() - 1);
		}
		const auto slot = free_slots.back();
		free_slots.pop_back();
		return slot;
	}

	CODEC codec;
	typename Slots::Keys encoded;
	const idx_t limit;
	typename Slots::Keys slots;
	std::vector<uint32_t> free_slots;
	Plan encoded_plan;
	Plan plan;
	irs::ordering::TopRows<typename Plan::Keys> smallest;
	irs::ScratchVector<WordRow> batch;
	irs::ScratchVector<WordRow> spare;
	irs::ScratchVector<uint32_t> run_ends;
	irs::containers::FlatHashSet<uint32_t, SlotHash, SlotEqual> kept;
	bool may_repeat = false;
	idx_t added_keys = 0;
};

} // namespace duckdb
