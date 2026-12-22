#include "iresearch/common/sorting/sort_key_boundary.hpp"

#include "iresearch/common/value_operations/value_operations.hpp"
#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/common/vector/dictionary_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/utils/string.hpp"

#include <absl/algorithm/container.h>
#include <span>

namespace duckdb {

SortKeyBoundary::SortKeyBoundary(const LogicalType &first_type, OrderModifiers first_modifiers_p,
                                 std::shared_ptr<DynamicFilterData> dynamic_filter_p)
    : dynamic_filter(std::move(dynamic_filter_p)), first_modifiers(first_modifiers_p), first_value(first_type, 1) {
}

bool SortKeyBoundary::Get(std::string &result) const {
	const absl::ReaderMutexLock guard {lock};
	if (is_set) {
		result = key;
	}
	return is_set;
}

bool SortKeyBoundary::Update(string_t new_key) {
	const auto prefix = irs::HeadAt(irs::ViewCast<irs::byte_type>(new_key.AsView()), 0);
	if (prefix > key_prefix.load(std::memory_order_relaxed)) {
		return false;
	}
	Value value;
	{
		const absl::MutexLock guard {lock};
		if (is_set && !(new_key < string_t(key))) {
			return false;
		}
		key = new_key.GetString();
		is_set = true;
		key_prefix.store(prefix, std::memory_order_relaxed);
		version.store(version.load(std::memory_order_relaxed) + 1, std::memory_order_release);
		if (!dynamic_filter) {
			return true;
		}
		FlatVector::ValidityMutable(first_value).SetAllValid(1);
		CreateSortKeyHelpers::DecodeSortKey(new_key, first_value, 0, first_modifiers);
		value = first_value.GetValue(0);
		if (value.IsNull() || (!dynamic_value.IsNull() && ValueOperations::NotDistinctFrom(value, dynamic_value))) {
			return true;
		}
		dynamic_value = value;
	}
	dynamic_filter->SetValue(std::move(value));
	return true;
}

void SortKeyBoundary::Contribute(idx_t producer, std::vector<Quantile> quantiles, idx_t limit) {
	std::string bound;
	{
		const absl::MutexLock guard {lock};
		if (producer >= reports.size()) {
			reports.resize(producer + 1);
		}
		reports[producer] = std::move(quantiles);
		points.clear();
		idx_t total = 0;
		for (auto &report : reports) {
			idx_t counted = 0;
			for (auto &quantile : report) {
				if (!is_set || quantile.key < key) {
					points.push_back({&quantile.key, quantile.rows - counted});
					total += quantile.rows - counted;
				}
				counted = quantile.rows;
			}
		}
		if (total < limit) {
			return;
		}
		const auto by_key = [](const Point &l, const Point &r) {
			return *l.key < *r.key;
		};
		auto first = points.begin();
		auto last = points.end();
		auto need = limit;
		while (last - first > 1) {
			const auto mid = first + (last - first) / 2;
			const std::span<Point> range(first, last);
			absl::c_nth_element(range, range.begin() + (mid - first), by_key);
			idx_t left = 0;
			for (auto it = first; it != mid; ++it) {
				left += it->rows;
			}
			if (left >= need) {
				last = mid;
			} else if (left + mid->rows >= need) {
				first = mid;
				break;
			} else {
				need -= left + mid->rows;
				first = mid + 1;
			}
		}
		bound = *first->key;
	}
	Update(string_t(bound));
}

void SortKeyBoundary::Reset() {
	const absl::MutexLock guard {lock};
	key.clear();
	is_set = false;
	key_prefix.store(~uint64_t(0), std::memory_order_relaxed);
	reports.clear();
	dynamic_value = Value();
	version.store(version.load(std::memory_order_relaxed) + 1, std::memory_order_release);
	if (dynamic_filter) {
		dynamic_filter->Reset();
	}
}

SortKeyBoundaryFilter::SortKeyBoundaryFilter(Allocator &allocator, const std::vector<LogicalType> &types,
                                             std::vector<OrderModifiers> modifiers_p)
    : modifiers(std::move(modifiers_p)), comparison_cache(allocator, LogicalType::TINYINT),
      comparison(comparison_cache), ties(STANDARD_VECTOR_SIZE) {
	D_ASSERT(modifiers.size() == types.size());
	compare_chunk.InitializeEmpty(types);
	boundary_values.Initialize(allocator, types);
}

bool SortKeyBoundaryFilter::Refresh(const SortKeyBoundary &boundary) {
	const auto current = boundary.Version();
	if (current == version) {
		return is_set;
	}
	version = current;
	is_set = boundary.Get(key);
	if (is_set) {
		boundary_values.Reset();
		CreateSortKeyHelpers::DecodeSortKey(string_t(key), boundary_values, 0, modifiers);
		for (auto &column : boundary_values.data) {
			column.SetVectorType(VectorType::CONSTANT_VECTOR);
		}
	}
	return is_set;
}

void SortKeyBoundaryFilter::Compare(const Vector &input, idx_t col, Vector &result, idx_t count) {
	const auto &modifier = modifiers[col];
	const bool descending = modifier.order_type == OrderType::DESCENDING;
	if (descending == (modifier.null_type == OrderByNullType::NULLS_FIRST)) {
		VectorOperations::DistinctComparatorFill(input, boundary_values.data[col], result, count);
	} else {
		VectorOperations::DistinctComparatorNullsFirstFill(input, boundary_values.data[col], result, count);
	}
}

const int8_t *SortKeyBoundaryFilter::DictionaryOrders(const Vector &input, idx_t count) {
	static constexpr idx_t MAX_DICTIONARY_SIZE_THRESHOLD = 20000;
	if (input.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
		return nullptr;
	}
	const auto size = DictionaryVector::DictionarySize(input);
	const auto &id = DictionaryVector::DictionaryId(input);
	if (!size.IsValid() || id.empty() || size.GetIndex() >= MAX_DICTIONARY_SIZE_THRESHOLD) {
		return nullptr;
	}
	const auto dictionary_size = size.GetIndex();
	if (id != dictionary_id || version != dictionary_version) {
		if (dictionary_size > STANDARD_VECTOR_SIZE && 2 * count <= STANDARD_VECTOR_SIZE) {
			return nullptr;
		}
		if (dictionary_size > dictionary_capacity) {
			dictionary_orders = std::make_unique<Vector>(LogicalType::TINYINT, dictionary_size);
			dictionary_capacity = dictionary_size;
		}
		dictionary_id.clear();
		boundary_values.SetChildCardinality(dictionary_size);
		Compare(DictionaryVector::Child(input), 0, *dictionary_orders, dictionary_size);
		boundary_values.SetChildCardinality(count);
		dictionary_orders->Flatten();
		dictionary_id = id;
		dictionary_version = version;
	}
	return FlatVector::GetData<int8_t>(*dictionary_orders);
}

void SortKeyBoundaryFilter::GatherOrders(const int8_t *dictionary, const Vector &input, idx_t count) {
	comparison.ResetFromCache(comparison_cache);
	const auto &rows = DictionaryVector::SelVector(input);
	auto result = FlatVector::GetDataMutable<int8_t>(comparison);
	for (idx_t i = 0; i < count; i++) {
		result[i] = dictionary[rows.get_index(i)];
	}
	FlatVector::SetSize(comparison, count);
}

void SortKeyBoundaryFilter::Orders(const Vector &input, idx_t col, idx_t count) {
	if (const auto dictionary = col == 0 ? DictionaryOrders(input, count) : nullptr) {
		GatherOrders(dictionary, input, count);
		return;
	}
	comparison.ResetFromCache(comparison_cache);
	Compare(input, col, comparison, count);
}

idx_t SortKeyBoundaryFilter::Select(const SortKeyBoundary &boundary, DataChunk &keys, const bool inclusive,
                                    SelectionVector &sel) {
	const auto count = keys.size();
	if (!Refresh(boundary)) {
		return count;
	}
	boundary_values.SetChildCardinality(count);
	const auto sel_data = sel.data();
	const auto tie_data = ties.data();
	idx_t selected = 0;
	auto tied = count;
	bool all_tied = true;
	const auto take_ties = [&] {
		if (all_tied) {
			return count;
		}
		std::copy_n(tie_data, tied, sel_data + selected);
		return selected + tied;
	};
	for (idx_t col = 0; col < modifiers.size() && tied != 0; col++) {
		auto &input = compare_chunk.data[col];
		if (all_tied) {
			input.Reference(keys.data[col]);
		} else {
			input.Slice(keys.data[col], ties, tied);
		}
		Orders(input, col, tied);
		const auto before = modifiers[col].order_type == OrderType::DESCENDING ? int8_t(1) : int8_t(-1);
		if (comparison.GetVectorType() == VectorType::CONSTANT_VECTOR) {
			const auto order = *ConstantVector::GetData<int8_t>(comparison);
			if (order == 0) {
				continue;
			}
			return order == before ? take_ties() : selected;
		}
		const auto orders = FlatVector::GetData<int8_t>(comparison);
		bool any_before = false;
		bool any_after = false;
		bool any_tie = false;
		for (idx_t i = 0; i < tied; i++) {
			any_before |= orders[i] == before;
			any_after |= orders[i] == -before;
			any_tie |= orders[i] == 0;
		}
		if (!any_before && !any_after) {
			continue;
		}
		if (all_tied && !any_after && (!any_tie || (inclusive && col + 1 == modifiers.size()))) {
			return count;
		}
		idx_t still_tied = 0;
		for (idx_t i = 0; i < tied; i++) {
			const auto row = all_tied ? sel_t(i) : tie_data[i];
			sel_data[selected] = row;
			selected += orders[i] == before;
			tie_data[still_tied] = row;
			still_tied += orders[i] == 0;
		}
		tied = still_tied;
		all_tied = false;
	}
	return inclusive ? take_ties() : selected;
}

} // namespace duckdb
