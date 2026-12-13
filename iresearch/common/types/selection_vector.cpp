#include "iresearch/common/types/selection_vector.hpp"

#include "iresearch/common/printer.hpp"
#include "iresearch/common/to_string.hpp"
#include "iresearch/common/algorithm.hpp"
#include "iresearch/common/bit_utils.hpp"
#include "iresearch/utils/bit_utils.hpp"

#include <absl/algorithm/container.h>
#include <span>

namespace duckdb {

SelectionData::SelectionData(idx_t count) {
	owned_data = Allocator::DefaultAllocator().Allocate(MaxValue<idx_t>(count, 1) * sizeof(sel_t));
#ifdef DEBUG
	auto data_ptr = reinterpret_cast<sel_t *>(owned_data.get());
	for (idx_t i = 0; i < count; i++) {
		data_ptr[i] = std::numeric_limits<sel_t>::max();
	}
#endif
}

SelectionData::~SelectionData() = default;

void SelectionVector::Sort(idx_t count) {
	const std::span<sel_t> selection(sel_vector, count);
	absl::c_sort(selection);
}

// LCOV_EXCL_STOP

buffer_ptr<SelectionData> SelectionVector::Slice(const SelectionVector &sel, idx_t count) const {
	auto data = make_buffer<SelectionData>(count);
	auto result_ptr = reinterpret_cast<sel_t *>(data->owned_data.get());
	// for every element, we perform result[i] = target[new[i]]
	for (idx_t i = 0; i < count; i++) {
		auto new_idx = sel.get_index(i);
		auto idx = this->get_index(new_idx);
		result_ptr[i] = UnsafeNumericCast<sel_t>(idx);
	}
	return data;
}

idx_t SelectionVector::SliceInPlace(const SelectionVector &source, idx_t count) {
	for (idx_t i = 0; i < count; ++i) {
		set_index(i, get_index(source.get_index(i)));
	}

	return count;
}

idx_t SelectionVector::SelectMask(const uint64_t *mask, idx_t count, const SelectionVector *sel, idx_t rows) {
	D_ASSERT(count <= capacity);
	const auto *source = sel ? sel->data() : nullptr;
	const auto full_words = count / 64;
	const auto bits = rows == DConstants::INVALID_INDEX ? irs::CountBits(mask, full_words) : rows;
	auto *out = source ? irs::CompressMask(source, mask, full_words, bits, sel_vector)
	                   : irs::MaterializeMask(0, mask, full_words, bits, sel_vector);
	const auto first = full_words * 64;
	auto tail = count % 64 == 0 ? 0 : mask[full_words] & ((uint64_t(1) << (count % 64)) - 1);
	for (; tail != 0; tail &= tail - 1) {
		const auto row = first + CountZeros<uint64_t>::Trailing(tail);
		*out++ = source ? source[row] : UnsafeNumericCast<sel_t>(row);
	}
	return UnsafeNumericCast<idx_t>(out - sel_vector);
}

void SelectionVector::Verify(idx_t count, idx_t vector_size) const {
#ifdef D_ASSERT_IS_ENABLED
	DUCKDB_DEBUG_VERIFY_GUARD();
	D_ASSERT(vector_size >= 1);
	for (idx_t i = 0; i < count; i++) {
		auto index = get_index(i);
		if (index >= vector_size) {
			throw InternalException(
			    "Provided SelectionVector is invalid, index %d points to %d, which is out of range. "
			    "the valid range (0-%d)",
			    i, index, vector_size - 1);
		}
	}
#endif
}

idx_t SelectionVector::GetAllocationSize() const {
	if (!selection_data) {
		return 0;
	}
	return selection_data->owned_data.GetSize();
}

} // namespace duckdb
