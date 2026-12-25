//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/filter/table_filter_bloom_function.cpp
//
//
//===----------------------------------------------------------------------===//

#include "iresearch/planner/filter/table_filter_functions.hpp"
#include "iresearch/planner/filter/table_filter_function_helpers.hpp"

#include "iresearch/common/operator/cast_operators.hpp"
#include "iresearch/common/operator/subtract.hpp"
#include "iresearch/common/type_util.hpp"
#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/common/vector_size.hpp"
#include "iresearch/execution/expression_executor_state.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/storage/statistics/numeric_stats.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/utils/blocked_bloom.hpp"

#include <absl/numeric/int128.h>
#include <absl/strings/str_cat.h>
#include <cmath>

namespace duckdb {

//! A filter is sized from a cardinality estimate, so never let it claim more than this share of the memory budget
static constexpr idx_t MAX_MEMORY_FRACTION = 64;

void BloomFilter::Initialize(ClientContext &context_p, idx_t number_of_rows, idx_t max_bitmap_bytes,
                             Initialization initialization_p) {
	// a published filter is shared with probe-side consumers and must stay immutable
	D_ASSERT(!published);
	BufferManager &buffer_manager = BufferManager::GetBufferManager(context_p);

	// a capped filter stays complete - fewer blocks only raise the false positive rate, and Seal drops a
	// filter that ended up too dense to reject anything
	const idx_t budget_bytes = std::min(buffer_manager.GetMaxMemory() / MAX_MEMORY_FRACTION, max_bitmap_bytes);
	num_blocks = std::min(irs::bloom::BlocksFor(number_of_rows), irs::bloom::BlocksWithin(budget_bytes));

	const auto allocation_size = 64 + GetBitmapSize();
	if (buf_.GetSize() < allocation_size) {
		buf_ = buffer_manager.GetBufferAllocator().TryAllocateHuge(allocation_size);
	}
	// Reused read buffers need the same cache-line alignment as fresh build buffers.
	bf = reinterpret_cast<uint64_t *>((64ULL + reinterpret_cast<uint64_t>(buf_.get())) & ~63ULL);
	initialization = initialization_p;
	if (initialization == Initialization::IMMEDIATE) {
		std::fill_n(bf, num_blocks, 0);
	}

	initialized = true;
	sealed = false;
	useful = false;
}

void BloomFilter::InitializeRange(idx_t begin, idx_t end, idx_t total) {
	if (initialization != Initialization::DEFERRED || sealed) {
		return;
	}
	D_ASSERT(initialized);
	D_ASSERT(begin <= end && end <= total);
	const auto block_at = [&](idx_t entry) {
		return static_cast<idx_t>(absl::uint128(entry) * num_blocks / total);
	};
	std::fill(bf + block_at(begin), bf + block_at(end), 0);
}

void BloomFilter::Seal(ClientContext &context) {
	if (!initialized || sealed) {
		sealed = true;
		return;
	}
	double density = irs::bloom::Density(Blocks());
	// a density of exactly zero means no key was ever inserted, so there is nothing to fold down
	if (density > 0.0) {
		const auto wanted = irs::bloom::BlocksFor(irs::bloom::KeysOf(density, num_blocks));
		const auto initial_blocks = num_blocks;
		while (num_blocks % 2 == 0 && num_blocks / 2 >= wanted) {
			irs::bloom::Halve(Blocks());
			num_blocks /= 2;
		}
		if (num_blocks != initial_blocks) {
			density = irs::bloom::Density(Blocks());
		}
	}
	// Keep modest spare capacity; reuse can shrink the active size even without folding.
	if (num_blocks <= (buf_.GetSize() - 64) / sizeof(uint64_t) / 4) {
		auto &allocator = BufferManager::GetBufferManager(context).GetBufferAllocator();
		auto compacted_buf = allocator.TryAllocateHuge(64 + num_blocks * sizeof(uint64_t));
		auto compacted_bf =
		    reinterpret_cast<uint64_t *>((64ULL + reinterpret_cast<uint64_t>(compacted_buf.get())) & ~63ULL);
		std::copy_n(bf, num_blocks, compacted_bf);
		buf_ = std::move(compacted_buf);
		bf = compacted_bf;
	}
	sealed = true;
	// a filter that accepts more than the scan-time policy tolerates gets paused on its first vectors anyway,
	// so it is not worth the memory it holds or the hashing it costs
	float selectivity_threshold;
	idx_t n_vectors_to_check;
	GetThresholdAndVectorsToCheck(SelectivityOptionalFilterType::BF, selectivity_threshold, n_vectors_to_check);
	useful =
	    std::pow(density, static_cast<double>(irs::bloom::kBitsPerHash)) < static_cast<double>(selectivity_threshold);
}

BloomFilter::ReadView BloomFilter::GetReadView() const {
	D_ASSERT(initialized && sealed);
	return ReadView({bf, num_blocks});
}

void BloomFilter::InsertHashes(const Vector &hashes_v, const SelectionVector &sel, const idx_t count) {
	D_ASSERT(initialized && !sealed);
	D_ASSERT(hashes_v.GetType() == LogicalType::HASH);
	const auto hashes = FlatVector::GetData<hash_t>(hashes_v);
	// VectorOperations::Hash produces a constant vector for a constant input, and a flat one otherwise
	if (hashes_v.GetVectorType() == VectorType::CONSTANT_VECTOR) {
		irs::bloom::Insert(Blocks(), hashes, nullptr, std::min<idx_t>(count, 1));
		return;
	}
	D_ASSERT(hashes_v.GetVectorType() == VectorType::FLAT_VECTOR);
	irs::bloom::Insert(Blocks(), hashes, sel.IsSet() ? sel.data() : nullptr, count);
}

void BloomFilter::InsertHashes(const Vector &hashes_v) {
	InsertHashes(hashes_v, *FlatVector::IncrementalSelectionVector(), hashes_v.size());
}

idx_t BloomFilter::ReadView::LookupHashes(const Vector &hashes_v, optional_ptr<const SelectionVector> sel,
                                          SelectionVector &result_sel, const idx_t count) const {
	D_ASSERT(hashes_v.GetVectorType() == VectorType::FLAT_VECTOR);
	D_ASSERT(hashes_v.GetType() == LogicalType::HASH);
	return irs::bloom::Lookup(blocks, FlatVector::GetData<hash_t>(hashes_v),
	                          sel && sel->IsSet() ? sel->data() : nullptr, count, result_sel.data());
}

bool BloomFilter::ReadView::LookupOne(const uint64_t hash) const {
	return irs::bloom::Contains(blocks, hash);
}

BloomFilterFunctionData::BloomFilterFunctionData(std::shared_ptr<const BloomFilter> filter_p, bool filters_null_values_p,
                                                 const std::string &key_column_name_p, const LogicalType &key_type_p,
                                                 float selectivity_threshold_p, idx_t n_vectors_to_check_p)
    : filter(std::move(filter_p)), filters_null_values(filters_null_values_p), key_column_name(key_column_name_p),
      key_type(key_type_p), selectivity_threshold(selectivity_threshold_p), n_vectors_to_check(n_vectors_to_check_p) {
}

std::unique_ptr<FunctionData> BloomFilterFunctionData::Copy() const {
	return std::make_unique<BloomFilterFunctionData>(filter, filters_null_values, key_column_name, key_type,
	                                          selectivity_threshold, n_vectors_to_check);
}

bool BloomFilterFunctionData::Equals(const FunctionData &other_p) const {
	auto &other = other_p.Cast<BloomFilterFunctionData>();
	return filter.get() == other.filter.get() && filters_null_values == other.filters_null_values &&
	       key_column_name == other.key_column_name && key_type == other.key_type;
}

struct BloomFilterLocalState : public SelectivityTrackingLocalState {
	BloomFilterLocalState(idx_t n_vectors_to_check, float selectivity_threshold)
	    : SelectivityTrackingLocalState(n_vectors_to_check, selectivity_threshold), hashes(LogicalType::HASH) {
	}

	void Prepare(idx_t count) {
		if (count <= capacity) {
			return;
		}
		hashes.Initialize(VectorDataInitialization::UNINITIALIZED, count);
		bloom_sel.Initialize(count);
		capacity = count;
	}

	Vector hashes;
	SelectionVector bloom_sel;
	SelectionVector result_sel;
	idx_t capacity = 0;
};

static idx_t SelectBloomFilter(Vector &input, const BloomFilterFunctionData &func_data, BloomFilterLocalState &state,
                               SelectionVector &result_sel, idx_t count) {
	D_ASSERT(func_data.filter);
	state.Prepare(count);
	auto &hashes = state.hashes;
	VectorOperations::Hash(input, hashes, count);
	auto validity = input.Validity();
	auto &bloom_sel = validity.CannotHaveNull() ? result_sel : state.bloom_sel;
	const auto view = func_data.filter->GetReadView();
	idx_t bloom_count;
	if (hashes.GetVectorType() == VectorType::CONSTANT_VECTOR) {
		bloom_count = view.LookupOne(*ConstantVector::GetData<hash_t>(hashes)) ? count : 0;
		for (idx_t i = 0; i < bloom_count; i++) {
			bloom_sel.set_index(i, i);
		}
	} else {
		bloom_count = view.LookupHashes(hashes, nullptr, bloom_sel, count);
	}

	if (validity.CannotHaveNull()) {
		return bloom_count;
	}

	if (func_data.filters_null_values) {
		idx_t result_count = 0;
		for (idx_t i = 0; i < bloom_count; i++) {
			const auto row_idx = bloom_sel.get_index(i);
			result_sel.set_index(result_count, row_idx);
			result_count += validity.IsValid(row_idx);
		}
		return result_count;
	}

	idx_t result_count = 0;
	idx_t bloom_idx = 0;
	for (idx_t i = 0; i < count; i++) {
		const auto matched = bloom_idx < bloom_count && bloom_sel.get_index_unsafe(bloom_idx) == i;
		if (matched) {
			bloom_idx++;
		}
		bool passed;
		if (!validity.IsValid(i)) {
			passed = !func_data.filters_null_values;
		} else {
			passed = matched;
		}
		if (passed) {
			result_sel.set_index(result_count++, i);
		}
	}
	return result_count;
}

static std::unique_ptr<FunctionLocalState>
BloomFilterInitLocalState(ExpressionState &state, const BoundFunctionExpression &expr, FunctionData *bind_data) {
	auto &data = bind_data->Cast<BloomFilterFunctionData>();
	if (!data.filter) {
		return nullptr;
	}
	return std::make_unique<BloomFilterLocalState>(data.n_vectors_to_check, data.selectivity_threshold);
}

static idx_t BloomFilterSelect(DataChunk &args, ExpressionState &state, optional_ptr<const SelectionVector> sel,
                               optional_ptr<SelectionVector> true_sel, optional_ptr<SelectionVector> false_sel) {
	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &func_data = func_expr.BindInfo()->Cast<BloomFilterFunctionData>();
	auto local_state_ptr = ExecuteFunctionState::GetFunctionState(state);
	auto count = args.size();
	if (!func_data.filter) {
		return SetAllTrueSelection(count, sel, true_sel, false_sel);
	}
	D_ASSERT(local_state_ptr);
	auto &local_state = local_state_ptr->Cast<BloomFilterLocalState>();
	if (func_data.n_vectors_to_check != 0 && !local_state.IsActive()) {
		local_state.Update(0, 0);
		return SetAllTrueSelection(count, sel, true_sel, false_sel);
	}

	auto &result_true_sel = GetFilterResultSelection(count, sel, true_sel, local_state.result_sel);
	auto approved_count = SelectBloomFilter(args.data[0], func_data, local_state, result_true_sel, count);
	approved_count = TranslateSelection(count, sel, result_true_sel, approved_count, true_sel, false_sel);
	if (func_data.n_vectors_to_check != 0) {
		local_state.Update(approved_count, count);
	}
	return approved_count;
}

template <class T>
static FilterPropagateResult TemplatedBloomFilterPrune(const BloomFilter::ReadView &bf, const BaseStatistics &stats) {
	if (!NumericStats::HasMinMax(stats)) {
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	}

	const auto min = NumericStats::GetMin<T>(stats);
	const auto max = NumericStats::GetMax<T>(stats);
	if (min > max) {
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	}
	T range_typed;
	idx_t range;
	if (!TrySubtractOperator::Operation(max, min, range_typed) || !TryCast::Operation(range_typed, range) ||
	    range >= DEFAULT_STANDARD_VECTOR_SIZE) {
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	}

	T val = min;
	idx_t hits = 0;
	for (idx_t i = 0; i <= range; i++) {
		hits += bf.LookupOne(Hash(val));
		val += i < range;
	}

	if (hits == 0) {
		return FilterPropagateResult::FILTER_ALWAYS_FALSE;
	}
	if (hits == range + 1) {
		return FilterPropagateResult::FILTER_ALWAYS_TRUE;
	}
	return FilterPropagateResult::NO_PRUNING_POSSIBLE;
}

ScalarFunction BloomFilterScalarFun::GetFunction(const LogicalType &input_type) {
	ScalarFunction func(NAME, {input_type}, LogicalType::BOOLEAN, nullptr, TableFilterFunctions::Bind);
	func.GetSignature().GetParameter(0).SetName("col");
	func.SetInitStateCallback(BloomFilterInitLocalState);
	func.SetSelectCallback(BloomFilterSelect);
	func.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	func.SetFilterPruneCallback(BloomFilterScalarFun::FilterPrune);
	func.SetSerializeCallback(TableFilterFunctionSerialize);
	func.SetDeserializeCallback(TableFilterFunctionDeserialize);
	func.SetToStringCallback(TableFilterFunctionToString);
	return func;
}

std::string BloomFilterScalarFun::ToString(std::string_view column_name, std::string_view key_column_name) {
	return absl::StrCat(column_name, " IN BF(", key_column_name, ")");
}

FilterPropagateResult BloomFilterScalarFun::FilterPrune(const FunctionStatisticsPruneInput &input) {
	if (!input.bind_data) {
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	}
	auto &data = input.bind_data->Cast<BloomFilterFunctionData>();
	if (!data.filter || !data.filter->IsInitialized()) {
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	}
	if (!data.filters_null_values) {
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	}
	auto column_stats = input.ChildStats(0);
	if (!column_stats) {
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	}
	const auto key_type = data.key_type.InternalType();
	if (!TypeIsIntegral(key_type)) {
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	}
	return VisitPhysicalType(key_type, [&]<class T>() {
		if constexpr (NumericLimits<T>::IsIntegral() && !std::is_same_v<T, bool>) {
			return TemplatedBloomFilterPrune<T>(data.filter->GetReadView(), *column_stats);
		} else {
			return FilterPropagateResult::NO_PRUNING_POSSIBLE;
		}
	});
}

ScalarFunction TableFilterBloomFilterFun::GetFunction() {
	return BloomFilterScalarFun::GetFunction(LogicalType::ANY);
}

} // namespace duckdb
