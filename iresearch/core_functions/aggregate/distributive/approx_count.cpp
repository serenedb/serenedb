#include "iresearch/common/clustered_aggregate.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector/vector_iterator.hpp"
#include "iresearch/common/vector/vector_writer.hpp"
#include "iresearch/core_functions/aggregate/distributive_functions.hpp"
#include "iresearch/formats/byte_cursor.hpp"
#include "iresearch/utils/distinct_sketch.hpp"

#include <absl/algorithm/container.h>

#include <array>
#include <cmath>
#include <span>

namespace duckdb {

namespace {

using irs::DistinctCounter;

struct ArenaBytes {
	ArenaAllocator &allocator;

	data_ptr_t operator()(idx_t size) const {
		return allocator.AllocateAligned(size);
	}
};

struct ApproxCountDistinctFunction {
	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &input) {
		const ArenaBytes allocate {input.allocator};
		if (input.combine_type == AggregateCombineType::ALLOW_DESTRUCTIVE && source.Slots() > target.Slots()) {
			auto combined = source;
			combined.Merge(target, allocate);
			target = combined;
		} else {
			target.Merge(source, allocate);
		}
	}

	template <class STATE, class OP>
	static void RepeatedCombine(const STATE &source, STATE &target, AggregateInputData &input, idx_t) {
		Combine<STATE, OP>(source, target, input);
	}

	template <class T, class STATE>
	static void Finalize(STATE &state, T &target, AggregateFinalizeData &) {
		target = static_cast<T>(std::llround(state.Estimate()));
	}

	static bool IgnoreNull() {
		return true;
	}
};

void ApproxCountDistinctUpdate(Vector inputs[], AggregateInputData &aggr_input_data, idx_t input_count,
                               Vector &state_vector, idx_t count) {
	static constexpr idx_t PREFETCH_ROWS = 32;
	D_ASSERT(input_count == 1 && count <= STANDARD_VECTOR_SIZE);
	auto &input = inputs[0];
	Vector hash_vector(LogicalType::HASH, count);
	VectorOperations::Hash(input, hash_vector, count);

	std::array<sel_t, STANDARD_VECTOR_SIZE> rows;
	const auto valid = input.Validity().ValidRows(nullptr, count, rows.data());
	const auto states = state_vector.Values<DistinctCounter *>();
	const auto hashes = hash_vector.Values<hash_t>();
	const ArenaBytes allocate {aggr_input_data.allocator};
	for (idx_t first = 0; first < valid; first += PREFETCH_ROWS) {
		const auto block = std::span(rows).subspan(first, std::min(PREFETCH_ROWS, valid - first));
		for (const auto row : block) {
			states[row].GetValue()->Prefetch(hashes[row].GetValue());
		}
		for (const auto row : block) {
			states[row].GetValue()->Insert(hashes[row].GetValue(), allocate);
		}
	}
}

void ApproxCountDistinctClusterUpdate(Vector inputs[], AggregateInputData &aggr_input_data, idx_t input_count,
                                      const ClusteredAggr &clustered, idx_t count) {
	D_ASSERT(input_count == 1 && count <= STANDARD_VECTOR_SIZE);
	auto &input = inputs[0];
	Vector hash_vector(LogicalType::HASH, count);
	VectorOperations::Hash(input, hash_vector, count);

	const auto validity = input.Validity();
	const auto hashes = FlatVector::GetData<hash_t>(hash_vector);
	const auto constant = hash_vector.GetVectorType() == VectorType::CONSTANT_VECTOR;
	const ArenaBytes allocate {aggr_input_data.allocator};
	std::array<sel_t, STANDARD_VECTOR_SIZE> valid_rows;
	for (const auto &run : clustered.runs()) {
		auto &state = *reinterpret_cast<DistinctCounter *>(run.state);
		auto rows = run.sel;
		auto row_count = run.count;
		if (validity.CanHaveNull()) {
			row_count = validity.ValidRows(rows, row_count, valid_rows.data());
			rows = valid_rows.data();
		}
		if (row_count == 0) {
			continue;
		}
		if (constant) {
			state.Insert(*hashes, allocate);
		} else {
			state.Insert(hashes, rows, row_count, allocate);
		}
	}
}

//===--------------------------------------------------------------------===//
// State Export
//===--------------------------------------------------------------------===//
constexpr uint8_t STATE_FORMAT = 1;

struct ApproxCountDistinctStateErrors {
	[[noreturn]] static void Throw(const char *what) {
		throw InvalidInputException("Invalid approx_count_distinct state - %s", what);
	}
};

AggregateStateLayout ApproxCountDistinctGetStateType(AggregateLayoutInput &) {
	return AggregateStateLayout(LogicalType::BLOB, AlignValue<idx_t>(sizeof(DistinctCounter)));
}

void ApproxCountDistinctExportState(Vector &state_vector, AggregateFinalizeInputData &, Vector &result, idx_t count,
                                    idx_t offset) {
	const auto states = state_vector.Values<DistinctCounter *>();
	auto writer = FlatVector::Writer<string_t>(result, count, offset);
	std::array<uint32_t, DistinctCounter::kMaxTokens> tokens;
	for (idx_t i = 0; i < count; i++) {
		const auto &state = *states[i].GetValue();
		std::span<const uint32_t> words;
		if (state.HasRegisters()) {
			words = state.Registers();
		} else {
			idx_t token_count = 0;
			state.VisitTokens([&](uint32_t token) { tokens[token_count++] = token; });
			const auto used = std::span(tokens).first(token_count);
			absl::c_sort(used);
			words = used;
		}
		auto &blob = writer.WriteEmptyString(sizeof(STATE_FORMAT) + words.size_bytes());
		const auto data = blob.GetDataWriteable();
		data[0] = STATE_FORMAT;
		if (!words.empty()) {
			memcpy(data + sizeof(STATE_FORMAT), words.data(), words.size_bytes());
		}
		blob.Finalize();
	}
}

void ApproxCountDistinctImportState(AggregateImportInputData &input) {
	const auto count = input.input_vec.size();
	const auto entries = input.input_vec.Values<string_t>();
	const ArenaBytes allocate {input.allocator};
	for (idx_t i = 0; i < count; i++) {
		auto &state = *new (input.dest_buffer + i * input.layout.total_state_size) DistinctCounter();
		const auto entry = entries[i];
		if (!entry.IsValid()) {
			continue;
		}
		const auto &blob = entry.GetValue();
		ByteCursor<ApproxCountDistinctStateErrors> cursor(const_data_ptr_cast(blob.GetData()), blob.GetSize());
		if (cursor.ReadByte() != STATE_FORMAT) {
			ApproxCountDistinctStateErrors::Throw("unknown format");
		}
		std::array<irs::distinct::Register, DistinctCounter::kRegisters> registers;
		if (cursor.Remaining() == sizeof(registers)) {
			memcpy(registers.data(), cursor.ReadBytes(sizeof(registers)).data(), sizeof(registers));
			if (!irs::distinct::IsValid(registers)) {
				ApproxCountDistinctStateErrors::Throw("a register is out of range");
			}
			state.Merge(registers, allocate);
			continue;
		}
		if (cursor.Remaining() > DistinctCounter::kMaxTokens * sizeof(uint32_t)) {
			ApproxCountDistinctStateErrors::Throw("unexpected size");
		}
		while (!cursor.AtEnd()) {
			const auto token = cursor.ReadFixed<uint32_t>();
			if (!irs::distinct::IsToken(token)) {
				ApproxCountDistinctStateErrors::Throw("a value is out of range");
			}
			state.InsertToken(token, allocate);
		}
	}
}

AggregateFunction GetApproxCountDistinctFunction(const LogicalType &input_type) {
	auto fun =
	    AggregateFunction({}, LogicalTypeId::BIGINT, AggregateFunction::StateSize<DistinctCounter>,
	                      AggregateFunction::StateInitialize<DistinctCounter, ApproxCountDistinctFunction>,
	                      ApproxCountDistinctUpdate,
	                      AggregateFunction::StateCombine<DistinctCounter, ApproxCountDistinctFunction>,
	                      AggregateFunction::StateFinalize<DistinctCounter, int64_t, ApproxCountDistinctFunction>,
	                      ApproxCountDistinctClusterUpdate);
	fun.GetSignature().AddParameter("any", input_type);
	fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	fun.SetStateExportCallbacks(ApproxCountDistinctGetStateType, ApproxCountDistinctExportState,
	                            ApproxCountDistinctImportState);
	return fun;
}

} // namespace

AggregateFunction ApproxCountDistinctFun::GetFunction() {
	return GetApproxCountDistinctFunction(LogicalType::ANY);
}

} // namespace duckdb
