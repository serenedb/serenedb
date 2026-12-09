#include "iresearch/common/types/row/packed_keys.hpp"

#include "iresearch/common/types/hash.hpp"
#include "iresearch/common/types/null_value.hpp"

#include <algorithm>

namespace duckdb {

namespace {

enum PackStep : uint8_t {
	STORE_KEY = 1,
	HASH_FIRST = 2,
	HASH_COMBINE = 4,
	STORE_HASH = 8,
	INIT_VALIDITY = 16,
};

using PackStepAxis = irs::ArrayAxis<std::array<uint8_t, 8> {
    STORE_KEY, STORE_KEY | INIT_VALIDITY, STORE_KEY | HASH_FIRST, STORE_KEY | HASH_FIRST | INIT_VALIDITY,
    STORE_KEY | HASH_FIRST | STORE_HASH, STORE_KEY | HASH_FIRST | STORE_HASH | INIT_VALIDITY, STORE_KEY | HASH_COMBINE,
    STORE_KEY | HASH_COMBINE | STORE_HASH}>;

struct PackColumnInput {
	const UnifiedVectorFormat &format;
	const sel_t *index;
	idx_t count;
	data_ptr_t image;
	idx_t stride;
	idx_t value_offset;
	idx_t hash_offset;
	hash_t *hashes;
	data_ptr_t validity;
	idx_t validity_stride;
	uint8_t invalid;
};

template <class T, uint8_t STEP, bool INDEXED, bool NULLS>
DUCKDB_NOINLINE void PackColumn(const PackColumnInput &input) {
	const auto index = input.index;
	const auto count = input.count;
	const auto image = input.image;
	const auto stride = input.stride;
	const auto value_offset = input.value_offset;
	const auto hash_offset = input.hash_offset;
	const auto hashes = input.hashes;
	const auto validity = input.validity;
	const auto validity_stride = input.validity_stride;
	const auto invalid = input.invalid;
	const auto data = UnifiedVectorFormat::GetData<T>(input.format);
	const auto validity_mask = input.format.validity.GetData();
	const auto null_value = NullValue<T>();
	for (idx_t i = 0; i < count; i++) {
		const idx_t idx = INDEXED ? index[i] : i;
		auto key = data[idx];
		bool valid = true;
		if constexpr ((STEP & INIT_VALIDITY) != 0) {
			Store<uint64_t>(~uint64_t(0), image + i * stride);
		}
		if constexpr (NULLS) {
			valid = ValidityMask::RowIsValid(validity_mask[idx / ValidityMask::BITS_PER_VALUE],
			                                 idx % ValidityMask::BITS_PER_VALUE);
			key = valid ? key : null_value;
			validity[i * validity_stride] &= valid ? uint8_t(0xFF) : invalid;
		}
		if constexpr ((STEP & STORE_KEY) != 0) {
			Store<T>(key, image + i * stride + value_offset);
		}
		if constexpr ((STEP & (HASH_FIRST | HASH_COMBINE)) != 0) {
			const auto key_hash = valid ? Hash<T>(key) : NULL_VALUE_HASH;
			const auto hash = (STEP & HASH_FIRST) != 0 ? key_hash : CombineHashScalar(hashes[i], key_hash);
			hashes[i] = hash;
			if constexpr ((STEP & STORE_HASH) != 0) {
				Store<hash_t>(hash, image + i * stride + hash_offset);
			}
		}
	}
}

void PackKeyColumn(const uint8_t step, const PhysicalType type, const PackColumnInput &input) {
	const auto nulls = input.validity && !input.format.validity.AllValid();
	irs::Resolve<PackStepAxis>(step, [&]<uint8_t STEP> IRS_FORCE_INLINE {
		irs::Resolve<PackedKeys::KeyAxis>(type, [&]<class T> IRS_FORCE_INLINE {
			irs::Resolve(input.index != nullptr, [&]<bool INDEXED> IRS_FORCE_INLINE {
				irs::Resolve(nulls, [&]<bool NULLS> IRS_FORCE_INLINE { PackColumn<T, STEP, INDEXED, NULLS>(input); });
			});
		});
	});
}

const sel_t *KeyRowIndex(const UnifiedVectorFormat &format, const sel_t *rows, const idx_t count, sel_t *index) {
	if (!format.sel->IsSet()) {
		return rows;
	}
	if (!rows) {
		return format.sel->data();
	}
	for (idx_t i = 0; i < count; i++) {
		index[i] = format.sel->get_index_unsafe(rows[i]);
	}
	return index;
}

} // namespace

bool PackedKeys::Supported(const TupleDataLayout &layout, const idx_t key_count, const idx_t begin, const idx_t end) {
	if (key_count == 0 || end <= begin || end - begin > MAXIMUM_WIDTH) {
		return false;
	}
	for (idx_t col_idx = 0; col_idx < key_count; col_idx++) {
		if (!KeyAxis::Contains(layout.GetTypes()[col_idx].InternalType())) {
			return false;
		}
	}
	return true;
}

PackedKeys::PackedKeys(const TupleDataLayout &layout, const idx_t key_count, const idx_t begin, const idx_t end,
                       const optional_idx hash_offset_p, const bool validity_words_p)
    : begin(begin), width(end - begin), stride(MaxValue<idx_t>(width, sizeof(uint64_t))),
      validity_in_images(begin == 0 && layout.CanHaveNull()), validity_words(validity_words_p && layout.CanHaveNull()),
      validity_mask(key_count >= 64 ? ~uint64_t(0) : (uint64_t(1) << key_count) - 1) {
	D_ASSERT(Supported(layout, key_count, begin, end));
	D_ASSERT(!(validity_in_images && validity_words));
	const auto compared = (hash_offset_p.IsValid() ? hash_offset_p.GetIndex() : end) - begin;
	words = (compared + sizeof(uint64_t) - 1) / sizeof(uint64_t);
	tail = compared - MinValue<idx_t>(compared, sizeof(uint64_t));
	first_word_mask = compared >= sizeof(uint64_t) ? ~uint64_t(0) : (uint64_t(1) << (compared * 8)) - 1;
	types.reserve(key_count);
	offsets.reserve(key_count);
	for (idx_t col_idx = 0; col_idx < key_count; col_idx++) {
		types.push_back(layout.GetTypes()[col_idx].InternalType());
		offsets.push_back(layout.GetOffsets()[col_idx] - begin);
		D_ASSERT(offsets.back() + GetTypeIdSize(types.back()) <= width);
	}
	if (hash_offset_p.IsValid()) {
		D_ASSERT(hash_offset_p.GetIndex() >= begin && hash_offset_p.GetIndex() + sizeof(hash_t) <= end);
		hash_offset = hash_offset_p.GetIndex() - begin;
	}
}

const_data_ptr_t PackedKeys::Pack(const vector<TupleDataVectorFormat> &formats, const sel_t *rows, const idx_t count,
                                  data_ptr_t buffer, uint64_t validity[], hash_t hashes[],
                                  const bool compute_hashes) const {
	const auto key_count = types.size();
	if (validity_words) {
		std::fill_n(validity, count, ~uint64_t(0));
	}
	sel_t index[STANDARD_VECTOR_SIZE];
	for (idx_t col_idx = 0; col_idx < key_count; col_idx++) {
		const auto &format = formats[col_idx].unified;
		idx_t entry_idx;
		idx_t idx_in_entry;
		TupleDataLayout::ValidityBytes::GetEntryIndex(col_idx, entry_idx, idx_in_entry);
		data_ptr_t validity_bytes = nullptr;
		idx_t validity_stride = 0;
		if (validity_in_images) {
			validity_bytes = buffer + entry_idx;
			validity_stride = stride;
		} else if (validity_words) {
			validity_bytes = reinterpret_cast<data_ptr_t>(validity) + entry_idx;
			validity_stride = sizeof(uint64_t);
		}
		uint8_t step = STORE_KEY;
		if (compute_hashes) {
			step |= col_idx == 0 ? HASH_FIRST : HASH_COMBINE;
			if (col_idx + 1 == key_count && hash_offset.IsValid()) {
				step |= STORE_HASH;
			}
		}
		if (col_idx == 0 && validity_in_images) {
			step |= INIT_VALIDITY;
		}
		const PackColumnInput input {format,
		                             KeyRowIndex(format, rows, count, index),
		                             count,
		                             buffer,
		                             stride,
		                             offsets[col_idx],
		                             hash_offset.IsValid() ? hash_offset.GetIndex() : 0,
		                             hashes,
		                             validity_bytes,
		                             validity_stride,
		                             static_cast<uint8_t>(~(1U << idx_in_entry))};
		PackKeyColumn(step, types[col_idx], input);
	}
	if (hash_offset.IsValid() && !compute_hashes) {
		const auto &format = formats[key_count].unified;
		const PackColumnInput input {format,  KeyRowIndex(format, rows, count, index),
		                             count,   buffer,
		                             stride,  hash_offset.GetIndex(),
		                             0,       hashes,
		                             nullptr, 0,
		                             0};
		PackKeyColumn(STORE_KEY, PhysicalType::UINT64, input);
	}
	return buffer;
}

} // namespace duckdb
