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

#include "iresearch/core_functions/approx_set.hpp"

#include <algorithm>
#include <array>
#include <optional>
#include <span>

#include "iresearch/common/clustered_aggregate.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/vector_iterator.hpp"
#include "iresearch/common/vector/vector_writer.hpp"
#include "iresearch/core_functions/aggregate/distributive_functions.hpp"

namespace duckdb {

namespace {

using irs::SetCollector;
using irs::SetSketch;

struct ApproxSetOperation {
	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &input) {
		target.Merge(source, input.combine_type == AggregateCombineType::ALLOW_DESTRUCTIVE, input.allocator);
	}
};

class ApproxSetLimits {
public:
	ApproxSetLimits(Vector inputs[], idx_t input_count) {
		if (input_count == 2) {
			limits.emplace(inputs[1].Values<int64_t>());
		}
	}

	void Start(SetCollector &state, idx_t row) const {
		if (state.Empty()) {
			state.Initialize(limits ? Limit(row) : SetSketch::kDefaultLimit);
		}
	}

private:
	uint32_t Limit(idx_t row) const {
		const auto entry = (*limits)[row];
		if (!entry.IsValid()) {
			throw InvalidInputException("Invalid input for approx_set: k value cannot be NULL");
		}
		const auto limit = entry.GetValue();
		if (limit < SetSketch::kMinLimit || limit > SetSketch::kMaxLimit) {
			throw InvalidInputException("Invalid input for approx_set: k value must be between %d and %d",
			                            SetSketch::kMinLimit, SetSketch::kMaxLimit);
		}
		return UnsafeNumericCast<uint32_t>(limit);
	}

	std::optional<VectorIterator<int64_t>> limits;
};

void ApproxSetUpdate(Vector inputs[], AggregateInputData &aggr_input, idx_t input_count, Vector &state_vector,
                     idx_t count) {
	static constexpr idx_t PREFETCH_ROWS = 32;
	D_ASSERT(input_count <= 2 && count <= STANDARD_VECTOR_SIZE);
	const auto &input = inputs[0];
	Vector hash_vector(LogicalType::HASH, count);
	VectorOperations::Hash(input, hash_vector, count);

	std::array<sel_t, STANDARD_VECTOR_SIZE> rows;
	const auto valid = input.Validity().ValidRows(nullptr, count, rows.data());
	const auto states = state_vector.Values<SetCollector *>();
	const auto hashes = hash_vector.Values<hash_t>();
	const ApproxSetLimits limits(inputs, input_count);
	for (idx_t first = 0; first < valid; first += PREFETCH_ROWS) {
		const auto block = std::span(rows).subspan(first, std::min(PREFETCH_ROWS, valid - first));
		for (const auto row : block) {
			states[row].GetValue()->Prefetch(hashes[row].GetValue());
		}
		for (const auto row : block) {
			auto &state = *states[row].GetValue();
			limits.Start(state, row);
			state.Add(hashes[row].GetValue(), aggr_input.allocator);
		}
	}
}

void ApproxSetClusterUpdate(Vector inputs[], AggregateInputData &aggr_input, idx_t input_count,
                            const ClusteredAggr &clustered, idx_t count) {
	D_ASSERT(input_count <= 2 && count <= STANDARD_VECTOR_SIZE);
	const auto &input = inputs[0];
	Vector hash_vector(LogicalType::HASH, count);
	VectorOperations::Hash(input, hash_vector, count);

	const auto validity = input.Validity();
	const auto hashes = FlatVector::GetData<hash_t>(hash_vector);
	const auto constant = hash_vector.GetVectorType() == VectorType::CONSTANT_VECTOR;
	const ApproxSetLimits limits(inputs, input_count);
	std::array<sel_t, STANDARD_VECTOR_SIZE> valid_rows;
	for (const auto &run : clustered.runs()) {
		auto rows = run.sel;
		auto row_count = run.count;
		if (validity.CanHaveNull()) {
			row_count = validity.ValidRows(rows, row_count, valid_rows.data());
			rows = valid_rows.data();
		}
		if (row_count == 0) {
			continue;
		}
		auto &state = *reinterpret_cast<SetCollector *>(run.state);
		limits.Start(state, rows ? rows[0] : 0);
		if (constant) {
			state.Add(*hashes, aggr_input.allocator);
		} else {
			state.Add(hashes, rows, row_count, aggr_input.allocator);
		}
	}
}

void ApproxSetUnionUpdate(Vector inputs[], AggregateInputData &aggr_input, idx_t input_count, Vector &state_vector,
                          idx_t count) {
	D_ASSERT(input_count == 1);
	const auto sets = inputs[0].Values<string_t>();
	const auto states = state_vector.Values<SetCollector *>();
	SetSketch set;
	for (idx_t i = 0; i < count; i++) {
		const auto entry = sets[i];
		if (entry.IsValid()) {
			ApproxSetBlob::Read(entry.GetValue(), set);
			states[i].GetValue()->Add(set, aggr_input.allocator);
		}
	}
}

void ApproxSetUnionClusterUpdate(Vector inputs[], AggregateInputData &aggr_input, idx_t input_count,
                                 const ClusteredAggr &clustered, idx_t) {
	D_ASSERT(input_count == 1);
	const auto sets = inputs[0].Values<string_t>();
	SetSketch set;
	for (const auto &run : clustered.runs()) {
		auto &state = *reinterpret_cast<SetCollector *>(run.state);
		for (idx_t i = 0; i < run.count; i++) {
			const auto entry = sets[run.sel ? run.sel[i] : i];
			if (entry.IsValid()) {
				ApproxSetBlob::Read(entry.GetValue(), set);
				state.Add(set, aggr_input.allocator);
			}
		}
	}
}

void ApproxSetFinalize(Vector &state_vector, AggregateFinalizeInputData &, Vector &result, idx_t count, idx_t offset) {
	const auto states = state_vector.Values<SetCollector *>();
	auto writer = FlatVector::Writer<string_t>(result, count, offset);
	SetSketch set;
	for (idx_t i = 0; i < count; i++) {
		states[i].GetValue()->Finish(set);
		writer.WriteValue(string_t(ApproxSetBlob::Write(set).Bytes()));
	}
}

AggregateStateLayout ApproxSetGetStateType(AggregateLayoutInput &) {
	return AggregateStateLayout(LogicalType::BLOB, AlignValue<idx_t>(sizeof(SetCollector)));
}

void ApproxSetImportState(AggregateImportInputData &input) {
	const auto entries = input.input_vec.Values<string_t>();
	SetSketch set;
	for (idx_t i = 0; i < input.input_vec.size(); i++) {
		auto &state = *new (input.dest_buffer + i * input.layout.total_state_size) SetCollector();
		const auto entry = entries[i];
		if (entry.IsValid()) {
			ApproxSetBlob::Read(entry.GetValue(), set);
			state.Add(set, input.allocator);
		}
	}
}

std::unique_ptr<FunctionData> ApproxSetBindLimit(BindAggregateFunctionInput &input) {
	input.GetConstant(1);
	return nullptr;
}

AggregateFunction MakeApproxSet(aggregate_update_t update, aggregate_cluster_update_t cluster_update) {
	AggregateFunction fun({}, LogicalType::BLOB, AggregateFunction::StateSize<SetCollector>,
	                      AggregateFunction::StateInitialize<SetCollector, ApproxSetOperation>, update,
	                      AggregateFunction::StateCombine<SetCollector, ApproxSetOperation>, ApproxSetFinalize,
	                      cluster_update);
	fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	fun.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
	fun.SetDistinctDependent(AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT);
	fun.SetStateExportCallbacks(ApproxSetGetStateType, ApproxSetFinalize, ApproxSetImportState);
	fun.SetFallible();
	return fun;
}

} // namespace

AggregateFunctionSet ApproxSetFun::GetFunctions() {
	AggregateFunctionSet functions;
	auto fun = MakeApproxSet(ApproxSetUpdate, ApproxSetClusterUpdate);
	fun.GetSignature().AddParameter("x", LogicalType::ANY);
	functions.AddFunction(fun);
	fun.GetSignature().AddParameter("k", LogicalType::BIGINT);
	fun.SetBindCallback(ApproxSetBindLimit);
	functions.AddFunction(fun);
	return functions;
}

AggregateFunction ApproxSetUnionAggFun::GetFunction() {
	auto fun = MakeApproxSet(ApproxSetUnionUpdate, ApproxSetUnionClusterUpdate);
	fun.GetSignature().AddParameter("set", LogicalType::BLOB);
	return fun;
}

} // namespace duckdb
