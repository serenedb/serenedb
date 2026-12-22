//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/sorting/sort_key_boundary.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <absl/synchronization/mutex.h>
#include <span>
#include "iresearch/common/types/data_chunk.hpp"
#include "iresearch/common/types/selection_vector.hpp"
#include "iresearch/common/types/vector_cache.hpp"
#include "iresearch/function/create_sort_key.hpp"
#include "iresearch/planner/filter/table_filter_functions.hpp"

namespace duckdb {

class SortKeyBoundary {
public:
	SortKeyBoundary(const LogicalType &first_type, OrderModifiers first_modifiers,
	                std::shared_ptr<DynamicFilterData> dynamic_filter);

	idx_t Version() const {
		return version.load(std::memory_order_acquire);
	}
	struct Quantile {
		std::string key;
		idx_t row;
	};

	bool Get(std::string &result) const;
	bool Update(string_t key);
	void Contribute(std::span<const Quantile> quantiles, idx_t limit);
	void Reset();

private:
	struct Point {
		std::string key;
		idx_t rows;
	};

	mutable absl::Mutex lock;
	std::string key ABSL_GUARDED_BY(lock);
	bool is_set ABSL_GUARDED_BY(lock) = false;
	std::vector<Point> points ABSL_GUARDED_BY(lock);
	idx_t known_rows ABSL_GUARDED_BY(lock) = 0;
	std::atomic<idx_t> version {0};
	std::atomic<uint64_t> key_prefix {~uint64_t(0)};
	const std::shared_ptr<DynamicFilterData> dynamic_filter;
	const OrderModifiers first_modifiers;
	Vector first_value ABSL_GUARDED_BY(lock);
	Value dynamic_value ABSL_GUARDED_BY(lock);
};

class SortKeyBoundaryFilter {
public:
	SortKeyBoundaryFilter(Allocator &allocator, const std::vector<LogicalType> &types, std::vector<OrderModifiers> modifiers);

	idx_t Select(const SortKeyBoundary &boundary, DataChunk &keys, bool inclusive, SelectionVector &sel);
	bool Slice(const SortKeyBoundary &boundary, DataChunk &keys, DataChunk &rows, SelectionVector &sel);

private:
	bool Refresh(const SortKeyBoundary &boundary);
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
	std::string key;
	idx_t version = 0;
	bool is_set = false;
	std::unique_ptr<Vector> dictionary_orders;
	idx_t dictionary_capacity = 0;
	std::string dictionary_id;
	idx_t dictionary_version = 0;
};

} // namespace duckdb
