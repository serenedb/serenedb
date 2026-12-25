//===----------------------------------------------------------------------===//
//                         DuckDB
//===----------------------------------------------------------------------===//

#pragma once

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/types/selection_vector.hpp"
#include "iresearch/common/types/vector_cache.hpp"
#include "iresearch/function/create_sort_key.hpp"
#include "iresearch/planner/filter/table_filter_functions.hpp"
#include "iresearch/utils/published.hpp"

namespace duckdb {

class SortKeyBoundary {
public:
	SortKeyBoundary(const LogicalType &first_type, OrderModifiers first_modifiers,
	                std::shared_ptr<DynamicFilterData> dynamic_filter);

	const irs::Published<std::string> &Key() const {
		return key;
	}
	void Update(string_t new_key);
	void Reset();

private:
	void UpdateFilter() ABSL_NO_THREAD_SAFETY_ANALYSIS;
	void SetFilter() ABSL_EXCLUSIVE_LOCKS_REQUIRED(filter_lock);

	irs::Published<std::string> key;
	absl::Mutex lock;
	std::string tightest ABSL_GUARDED_BY(lock);
	const std::shared_ptr<DynamicFilterData> dynamic_filter;
	const OrderModifiers first_modifiers;
	absl::Mutex filter_lock;
	irs::Published<std::string>::Reader filter_key ABSL_GUARDED_BY(filter_lock);
	Vector first_value ABSL_GUARDED_BY(filter_lock);
};

class SortKeyBoundaryFilter {
public:
	SortKeyBoundaryFilter(Allocator &allocator, const std::vector<LogicalType> &types, std::vector<OrderModifiers> modifiers);

	idx_t Select(const SortKeyBoundary &boundary, DataChunk &keys, bool inclusive, SelectionVector &sel);
	bool Slice(const SortKeyBoundary &boundary, DataChunk &keys, DataChunk &rows, SelectionVector &sel);

private:
	void Refresh(const SortKeyBoundary &boundary);
	void Compare(const Vector &input, idx_t col, Vector &result, idx_t count);
	const int8_t *DictionaryOrders(const Vector &input, idx_t count);
	void GatherOrders(const int8_t *dictionary, const Vector &input, idx_t count);
	void Orders(const Vector &input, idx_t col, idx_t count);

	const std::vector<OrderModifiers> modifiers;
	DataChunk compare_chunk;
	DataChunk boundary_values;
	VectorCache comparison_cache;
	Vector comparison;
	SelectionVector ties;
	irs::Published<std::string>::Reader key;
	std::unique_ptr<Vector> dictionary_orders;
	idx_t dictionary_capacity = 0;
	std::string dictionary_id;
};

} // namespace duckdb
