#include "iresearch/common/clustered_aggregate.hpp"
#include "iresearch/common/operator/comparison_operators.hpp"
#include "iresearch/common/vector/dictionary_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/struct_vector.hpp"
#include "iresearch/common/vector/vector_iterator.hpp"
#include "iresearch/common/vector/vector_writer.hpp"
#include "iresearch/core_functions/aggregate/histogram_helpers.hpp"
#include "iresearch/core_functions/aggregate/holistic_functions.hpp"
#include "iresearch/utils/frequent_items.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <concepts>
#include <limits>
#include <span>
#include <type_traits>
#include <vector>

namespace duckdb {

namespace {

using irs::FrequentItems;

template <class T>
struct ApproxTopKNumbers {
	static constexpr bool HAS_TEXT = false;
	using Type = T;
	using Bits = std::conditional_t<
	    sizeof(T) == 1, uint8_t,
	    std::conditional_t<sizeof(T) == 2, uint16_t, std::conditional_t<sizeof(T) == 4, uint32_t, uint64_t>>>;

	ApproxTopKNumbers(const Vector &input, idx_t count) : ids(LogicalType::HASH, count) {
		UnifiedVectorFormat format;
		input.ToUnifiedFormat(format);
		const auto values = UnifiedVectorFormat::GetData<T>(format);
		const auto result = FlatVector::GetDataMutable<hash_t>(ids);
		if (format.sel->IsSet()) {
			for (idx_t i = 0; i < count; i++) {
				result[i] = FrequentItems::IdOf(Encode(values[format.sel->get_index(i)]));
			}
		} else {
			for (idx_t i = 0; i < count; i++) {
				result[i] = FrequentItems::IdOf(Encode(values[i]));
			}
		}
		FlatVector::SetSize(ids, count);
	}

	string_t Text(idx_t) const {
		return string_t(uint32_t(0));
	}

	static uint64_t Encode(T value) {
		if constexpr (std::floating_point<T>) {
			const auto bits = std::bit_cast<Bits>(value + T(0));
			const auto is_nan = static_cast<Bits>(Bits(0) - static_cast<Bits>(std::isnan(value)));
			return (bits & ~is_nan) | (std::bit_cast<Bits>(std::numeric_limits<T>::quiet_NaN()) & is_nan);
		} else {
			return static_cast<Bits>(value);
		}
	}
	static T Decode(uint64_t value) {
		return std::bit_cast<T>(static_cast<Bits>(value));
	}

	static T Get(const FrequentItems &items, uint32_t at) {
		return Decode(FrequentItems::ValueOf(items.Id(at)));
	}
	static void Store(T value, Vector &result, idx_t row) {
		FlatVector::GetDataMutable<T>(result)[row] = value;
	}

	Vector ids;
};

template <class T>
struct ApproxTopKWideNumbers {
	static constexpr bool HAS_TEXT = true;
	using Type = T;

	ApproxTopKWideNumbers(const Vector &input, idx_t count) : ids(LogicalType::HASH, count) {
		input.ToUnifiedFormat(format);
		VectorOperations::Hash(input, ids, count);
	}

	string_t Text(idx_t row) const {
		const auto value = UnifiedVectorFormat::GetData<T>(format) + format.sel->get_index(row);
		return string_t(const_char_ptr_cast(value), sizeof(T));
	}

	static T Get(const FrequentItems &items, uint32_t at) {
		return Load<T>(const_data_ptr_cast(items.Text(at).GetData()));
	}
	static void Store(T value, Vector &result, idx_t row) {
		FlatVector::GetDataMutable<T>(result)[row] = value;
	}

	UnifiedVectorFormat format;
	Vector ids;
};

struct ApproxTopKTexts {
	static constexpr bool HAS_TEXT = true;
	using Type = string_t;

	explicit ApproxTopKTexts(idx_t count) : ids(LogicalType::HASH, count) {
	}

	string_t Text(idx_t row) const {
		return UnifiedVectorFormat::GetData<string_t>(format)[format.sel->get_index(row)];
	}

	static string_t Get(const FrequentItems &items, uint32_t at) {
		return items.Text(at);
	}

	UnifiedVectorFormat format;
	Vector ids;
};

struct ApproxTopKStrings : ApproxTopKTexts {
	ApproxTopKStrings(const Vector &input, idx_t count) : ApproxTopKTexts(count) {
		input.ToUnifiedFormat(format);
		VectorOperations::Hash(input, ids, count);
	}

	static void Store(string_t value, Vector &result, idx_t row) {
		HistogramStringFunctor::HistogramFinalize<string_t>(value, result, row);
	}
};

struct ApproxTopKSortKeys : ApproxTopKTexts {
	ApproxTopKSortKeys(const Vector &input, idx_t count)
	    : ApproxTopKTexts(count), values(Vector::Ref(input)), keys(LogicalType::BLOB) {
		HistogramGenericFunctor::PrepareData(values, keys, format);
		VectorOperations::Hash(keys, ids, count);
	}

	static void Store(string_t value, Vector &result, idx_t row) {
		HistogramGenericFunctor::HistogramFinalize<string_t>(value, result, row);
	}

	Vector values;
	Vector keys;
};

struct ApproxTopKCodes {
	explicit ApproxTopKCodes(const Vector &input) {
		if (input.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
			return;
		}
		const auto dictionary_size = DictionaryVector::DictionarySize(input);
		if (dictionary_size.IsValid()) {
			codes = &DictionaryVector::SelVector(input);
			size = dictionary_size.GetIndex();
		}
	}

	bool FitIn(idx_t row_count) const {
		return codes && size <= row_count;
	}

	template <class ADD>
	void Visit(const sel_t *rows, idx_t row_count, ADD &&add) const {
		std::array<uint32_t, STANDARD_VECTOR_SIZE> counts;
		std::array<sel_t, STANDARD_VECTOR_SIZE> row_of;
		std::fill_n(counts.begin(), size, 0);
		for (idx_t i = 0; i < row_count; i++) {
			const auto row = rows ? rows[i] : UnsafeNumericCast<sel_t>(i);
			const auto code = codes->get_index(row);
			counts[code]++;
			row_of[code] = row;
		}
		for (idx_t code = 0; code < size; code++) {
			if (counts[code] != 0) {
				add(row_of[code], counts[code]);
			}
		}
	}

	const SelectionVector *codes = nullptr;
	idx_t size = 0;
};

uint32_t ApproxTopKLimit(const VectorIterator<int64_t> &limits, idx_t row) {
	const auto entry = limits[row];
	if (!entry.IsValid()) {
		throw InvalidInputException("Invalid input for approx_top_k: k value cannot be NULL");
	}
	const auto limit = entry.GetValue();
	if (limit <= 0) {
		throw InvalidInputException("Invalid input for approx_top_k: k value must be > 0");
	}
	if (limit >= FrequentItems::kMaxLimit) {
		throw InvalidInputException("Invalid input for approx_top_k: k value must be < %d", FrequentItems::kMaxLimit);
	}
	return UnsafeNumericCast<uint32_t>(limit);
}

struct ApproxTopKOperation {
	template <class STATE, class OP>
	static void Combine(const STATE &source, STATE &target, AggregateInputData &input) {
		if (source.Empty()) {
			return;
		}
		if (!target.Empty() && source.Limit() != target.Limit()) {
			throw NotImplementedException("Approx Top K - cannot combine approx_top_K with different k values. "
			                              "K values must be the same for all entries within the same group");
		}
		target.Merge(source, input.combine_type == AggregateCombineType::ALLOW_DESTRUCTIVE, input.allocator);
	}
};

template <class VALUES>
void ApproxTopKUpdate(Vector inputs[], AggregateInputData &aggr_input, idx_t input_count, Vector &state_vector,
                      idx_t count) {
	static constexpr idx_t PREFETCH_ROWS = 32;
	D_ASSERT(input_count == 2 && count <= STANDARD_VECTOR_SIZE);
	const auto &input = inputs[0];
	std::array<sel_t, STANDARD_VECTOR_SIZE> rows;
	const auto valid = input.Validity().ValidRows(nullptr, count, rows.data());
	const VALUES values(input, count);

	const auto ids = values.ids.template Values<hash_t>();
	const auto limits = inputs[1].Values<int64_t>();
	const auto states = state_vector.Values<FrequentItems *>();
	for (idx_t first = 0; first < valid; first += PREFETCH_ROWS) {
		const auto block = std::span(rows).subspan(first, std::min(PREFETCH_ROWS, valid - first));
		for (const auto row : block) {
			states[row].GetValue()->Prefetch(ids[row].GetValue());
		}
		for (const auto row : block) {
			auto &state = *states[row].GetValue();
			if (state.Empty()) {
				state.Initialize(ApproxTopKLimit(limits, row), VALUES::HAS_TEXT);
			}
			const auto id = ids[row].GetValue();
			if (!state.TryAdd(id, 1)) {
				state.Admit(id, 1, values.Text(row), aggr_input.allocator);
			}
		}
	}
}

template <class VALUES>
void ApproxTopKClusterUpdate(Vector inputs[], AggregateInputData &aggr_input, idx_t input_count,
                             const ClusteredAggr &clustered, idx_t count) {
	D_ASSERT(input_count == 2 && count <= STANDARD_VECTOR_SIZE);
	const auto &input = inputs[0];
	auto &arena = aggr_input.allocator;
	const auto constant = input.GetVectorType() == VectorType::CONSTANT_VECTOR;
	const auto validity = input.Validity();
	const ApproxTopKCodes codes(input);
	const VALUES values(input, count);
	const auto ids = FlatVector::GetData<hash_t>(values.ids);
	const auto limits = inputs[1].Values<int64_t>();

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
		auto &state = *reinterpret_cast<FrequentItems *>(run.state);
		if (state.Empty()) {
			state.Initialize(ApproxTopKLimit(limits, rows ? rows[0] : 0), VALUES::HAS_TEXT);
		}
		const auto add = [&](idx_t row, uint64_t weight) {
			if (!state.TryAdd(ids[row], weight)) {
				state.Admit(ids[row], weight, values.Text(row), arena);
			}
		};
		if (constant) {
			add(0, row_count);
		} else if (codes.FitIn(row_count)) {
			codes.Visit(rows, row_count, add);
		} else {
			state.Add(ids, rows, row_count, [&](idx_t row) { return values.Text(row); }, arena);
		}
	}
}

template <class VALUES>
class ApproxTopKOrder {
public:
	struct Entry {
		uint64_t count;
		typename VALUES::Type value;
	};

	std::span<const Entry> First(const FrequentItems &items, idx_t limit) {
		entries.clear();
		entries.reserve(items.Size());
		for (uint32_t at = 0; at < items.Size(); at++) {
			entries.push_back({items.Count(at), VALUES::Get(items, at)});
		}
		if (limit < entries.size()) {
			absl::c_nth_element(entries, entries.begin() + UnsafeNumericCast<ptrdiff_t>(limit), Before);
			entries.resize(limit);
		}
		absl::c_sort(entries, Before);
		return entries;
	}

private:
	static bool Before(const Entry &left, const Entry &right) {
		if (left.count != right.count) {
			return left.count > right.count;
		}
		return LessThan::Operation(left.value, right.value);
	}

	std::vector<Entry> entries;
};

template <class VALUES>
void ApproxTopKFinalize(Vector &state_vector, AggregateFinalizeInputData &, Vector &result, idx_t count, idx_t offset) {
	const auto states = state_vector.Values<FrequentItems *>();
	auto list_entries = FlatVector::Writer<list_entry_t>(result, count, offset);
	auto &child = ListVector::GetChildMutable(result);
	auto child_offset = ListVector::GetListSize(result);
	ApproxTopKOrder<VALUES> order;
	for (idx_t i = 0; i < count; i++) {
		const auto &state = *states[i].GetValue();
		if (state.Empty()) {
			list_entries.WriteNull();
			continue;
		}
		const auto entries = order.First(state, state.Limit());
		list_entries.WriteValue(list_entry_t(child_offset, entries.size()));
		ListVector::Reserve(result, child_offset + entries.size());
		for (const auto &entry : entries) {
			VALUES::Store(entry.value, child, child_offset++);
		}
	}
	ListVector::SetListSize(result, child_offset);
	result.Verify();
}

//===--------------------------------------------------------------------===//
// State Export
//===--------------------------------------------------------------------===//
AggregateStateLayout ApproxTopKGetStateType(AggregateLayoutInput &input) {
	child_list_t<LogicalType> value_children;
	value_children.emplace_back("value", input.function.GetArguments()[0]);
	value_children.emplace_back("count", LogicalType::UBIGINT);

	child_list_t<LogicalType> children;
	children.emplace_back("k", LogicalType::UBIGINT);
	children.emplace_back("values", LogicalType::LIST(LogicalType::STRUCT(std::move(value_children))));
	children.emplace_back("filter", LogicalType::LIST(LogicalType::UBIGINT));

	AggregateStateLayout layout;
	layout.type = LogicalType::STRUCT(std::move(children));
	layout.total_state_size = AlignValue<idx_t>(sizeof(FrequentItems));
	return layout;
}

template <class VALUES>
void ApproxTopKExportState(Vector &state_vector, AggregateFinalizeInputData &, Vector &result, idx_t count,
                           idx_t offset) {
	const auto states = state_vector.Values<FrequentItems *>();
	auto &fields = StructVector::GetEntries(result);
	auto &value_lists = fields[1];
	auto &tail_lists = fields[2];
	auto value_offset = ListVector::GetListSize(value_lists);
	auto tail_offset = ListVector::GetListSize(tail_lists);
	auto value_end = value_offset;
	auto tail_end = tail_offset;
	{
		auto &validity = FlatVector::ValidityMutable(result);
		auto limits = FlatVector::Writer<uint64_t>(fields[0], count, offset);
		auto value_entries = FlatVector::Writer<list_entry_t>(value_lists, count, offset);
		auto tail_entries = FlatVector::Writer<list_entry_t>(tail_lists, count, offset);
		for (idx_t i = 0; i < count; i++) {
			const auto &state = *states[i].GetValue();
			if (state.Empty()) {
				validity.SetInvalid(offset + i);
				limits.WriteNull();
				value_entries.WriteNull(list_entry_t(value_end, 0));
				tail_entries.WriteNull(list_entry_t(tail_end, 0));
				continue;
			}
			limits.WriteValue(state.Limit());
			value_entries.WriteValue(list_entry_t(value_end, state.Size()));
			tail_entries.WriteValue(list_entry_t(tail_end, state.TailSize()));
			value_end += state.Size();
			tail_end += state.TailSize();
		}
	}

	ListVector::Reserve(value_lists, value_end);
	ListVector::Reserve(tail_lists, tail_end);
	auto &value_fields = StructVector::GetEntries(ListVector::GetChildMutable(value_lists));
	const auto counts = FlatVector::GetDataMutable<uint64_t>(value_fields[1]);
	const auto tail = FlatVector::GetDataMutable<uint64_t>(ListVector::GetChildMutable(tail_lists));
	ApproxTopKOrder<VALUES> order;
	for (idx_t i = 0; i < count; i++) {
		const auto &state = *states[i].GetValue();
		if (state.Empty()) {
			continue;
		}
		for (const auto &entry : order.First(state, state.Size())) {
			VALUES::Store(entry.value, value_fields[0], value_offset);
			counts[value_offset] = entry.count;
			value_offset++;
		}
		for (uint32_t cell = 0; cell < state.TailSize(); cell++) {
			tail[tail_offset++] = state.TailCount(cell);
		}
	}
	D_ASSERT(value_offset == value_end && tail_offset == tail_end);
	ListVector::SetListSize(value_lists, value_end);
	ListVector::SetListSize(tail_lists, tail_end);
	for (auto &field : fields) {
		FlatVector::SetSize(field, offset + count);
	}
	FlatVector::SetSize(result, offset + count);
}

template <class VALUES>
class ApproxTopKImport {
public:
	ApproxTopKImport(const Vector &values_p, const Vector &counts_p, const Vector &tail_p)
	    : values(values_p, values_p.size()), ids(values.ids.template Values<hash_t>()), validity(values_p.Validity()),
	      counts(counts_p.Values<uint64_t>()), tail(tail_p.Values<uint64_t>()) {
	}

	void Read(uint64_t limit, const list_entry_t &value_entry, const list_entry_t &tail_entry, FrequentItems &state,
	          ArenaAllocator &arena) {
		if (limit > FrequentItems::kMaxLimit) {
			throw InvalidInputException("Requested 'k' (%d) is bigger than accepted max (%d)", limit,
			                            FrequentItems::kMaxLimit);
		}
		if (limit == 0) {
			throw InvalidInputException("Invalid approx_top_k state - k must be > 0");
		}
		state.Initialize(UnsafeNumericCast<uint32_t>(limit), VALUES::HAS_TEXT);
		const auto counters = FrequentItems::CountersFor(state.Limit());
		if (HasTail(tail_entry)) {
			if (value_entry.length < counters / 2) {
				throw InvalidInputException("Invalid approx_top_k state - the filter must be empty unless the state "
				                            "holds at least %d values",
				                            counters / 2);
			}
			if (tail_counts.size() != FrequentItems::CellsFor(state.Limit())) {
				ThrowSizeMismatch();
			}
			state.RestoreTail(tail_counts, arena);
		}
		if (value_entry.length > counters) {
			ThrowSizeMismatch();
		}
		auto previous = std::numeric_limits<uint64_t>::max();
		for (idx_t i = 0; i < value_entry.length; i++) {
			const auto at = value_entry.offset + i;
			const auto count_entry = counts[at];
			if (!validity.IsValid(at) || !count_entry.IsValid()) {
				throw InvalidInputException("Invalid approx_top_k state - the state values cannot be NULL");
			}
			const auto count = count_entry.GetValue();
			if (count == 0) {
				throw InvalidInputException("Invalid approx_top_k state - the state values must have a count > 0");
			}
			if (count > previous) {
				throw InvalidInputException(
				    "Invalid approx_top_k state - the state values must be ordered by descending count");
			}
			previous = count;
			const auto id = ids[at].GetValueUnsafe();
			if (state.Contains(id)) {
				throw InvalidInputException("Invalid approx_top_k state - the state values must be unique");
			}
			state.Restore(id, count, values.Text(at), arena);
		}
	}

private:
	[[noreturn]] static void ThrowSizeMismatch() {
		throw InvalidInputException("Invalid approx_top_k state - "
		                            "the values/filter sizes do not match the k value");
	}

	bool HasTail(const list_entry_t &entry) {
		tail_counts.clear();
		tail_counts.reserve(entry.length);
		bool used = false;
		for (idx_t i = 0; i < entry.length; i++) {
			const auto count = tail[entry.offset + i];
			if (!count.IsValid()) {
				throw InvalidInputException("Invalid approx_top_k state - the filter cannot hold NULL");
			}
			tail_counts.push_back(count.GetValue());
			used |= count.GetValue() != 0;
		}
		return used;
	}

	const VALUES values;
	VectorIterator<hash_t> ids;
	VectorValidityIterator validity;
	VectorIterator<uint64_t> counts;
	VectorIterator<uint64_t> tail;
	std::vector<uint64_t> tail_counts;
};

template <class VALUES>
void ApproxTopKImportState(AggregateImportInputData &input) {
	const auto count = input.input_vec.size();
	// the input can be any vector type (e.g. dictionary-encoded from a compressed scan) - flatten it so the
	// struct/list children can be read by position
	Vector input_vec(input.input_vec, 0, count);
	input_vec.Flatten();
	const auto validity = input_vec.Validity();
	const auto &fields = StructVector::GetEntries(input_vec);
	const auto limits = fields[0].Values<uint64_t>();
	const auto value_entries = fields[1].Values<list_entry_t>();
	const auto tail_entries = fields[2].Values<list_entry_t>();
	const auto &value_fields = StructVector::GetEntries(ListVector::GetChild(fields[1]));
	ApproxTopKImport<VALUES> import(value_fields[0], value_fields[1], ListVector::GetChild(fields[2]));
	for (idx_t i = 0; i < count; i++) {
		auto &state = *new (input.dest_buffer + i * input.layout.total_state_size) FrequentItems();
		if (!validity.IsValid(i)) {
			continue;
		}
		const auto limit = limits[i];
		const auto value_entry = value_entries[i];
		const auto tail_entry = tail_entries[i];
		if (!limit.IsValid() || !value_entry.IsValid() || !tail_entry.IsValid()) {
			throw InvalidInputException("Invalid approx_top_k state - the state fields cannot be NULL");
		}
		import.Read(limit.GetValue(), value_entry.GetValue(), tail_entry.GetValue(), state, input.allocator);
	}
}

//===--------------------------------------------------------------------===//
// Function
//===--------------------------------------------------------------------===//
template <class VALUES>
void SetApproxTopKValues(BoundAggregateFunction &function) {
	function.SetStateUpdateCallback(ApproxTopKUpdate<VALUES>);
	function.SetStateClusterUpdateCallback(ApproxTopKClusterUpdate<VALUES>);
	function.SetStateFinalizeCallback(ApproxTopKFinalize<VALUES>);
	function.SetExportAggregateStateCallback(ApproxTopKExportState<VALUES>);
	function.SetImportAggregateStateCallback(ApproxTopKImportState<VALUES>);
}

void SetApproxTopKType(BoundAggregateFunction &function, const LogicalType &type) {
	if (type.id() == LogicalTypeId::VARCHAR || type.id() == LogicalTypeId::BLOB) {
		SetApproxTopKValues<ApproxTopKStrings>(function);
		return;
	}
	switch (type.InternalType()) {
	case PhysicalType::BOOL:
	case PhysicalType::INT8:
		SetApproxTopKValues<ApproxTopKNumbers<int8_t>>(function);
		break;
	case PhysicalType::INT16:
		SetApproxTopKValues<ApproxTopKNumbers<int16_t>>(function);
		break;
	case PhysicalType::INT32:
		SetApproxTopKValues<ApproxTopKNumbers<int32_t>>(function);
		break;
	case PhysicalType::INT64:
		SetApproxTopKValues<ApproxTopKNumbers<int64_t>>(function);
		break;
	case PhysicalType::INT128:
		SetApproxTopKValues<ApproxTopKWideNumbers<hugeint_t>>(function);
		break;
	case PhysicalType::UINT8:
		SetApproxTopKValues<ApproxTopKNumbers<uint8_t>>(function);
		break;
	case PhysicalType::UINT16:
		SetApproxTopKValues<ApproxTopKNumbers<uint16_t>>(function);
		break;
	case PhysicalType::UINT32:
		SetApproxTopKValues<ApproxTopKNumbers<uint32_t>>(function);
		break;
	case PhysicalType::UINT64:
		SetApproxTopKValues<ApproxTopKNumbers<uint64_t>>(function);
		break;
	case PhysicalType::UINT128:
		SetApproxTopKValues<ApproxTopKWideNumbers<uhugeint_t>>(function);
		break;
	case PhysicalType::FLOAT:
		SetApproxTopKValues<ApproxTopKNumbers<float>>(function);
		break;
	case PhysicalType::DOUBLE:
		SetApproxTopKValues<ApproxTopKNumbers<double>>(function);
		break;
	default:
		SetApproxTopKValues<ApproxTopKSortKeys>(function);
		break;
	}
}

std::unique_ptr<FunctionData> ApproxTopKBind(BindAggregateFunctionInput &input) {
	auto &function = input.GetBoundFunction();
	auto &arguments = input.GetArguments();
	for (auto &arg : arguments) {
		if (arg->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
			throw ParameterNotResolvedException();
		}
	}
	//	k must be constant
	auto k = input.GetConstant(1);
	const auto type = arguments[0]->GetReturnType();
	SetApproxTopKType(function, type);
	// resolve the (originally ANY) value argument type so the exported state layout uses the actual input type
	function.GetArguments()[0] = type;
	function.SetReturnType(LogicalType::LIST(type));
	return nullptr;
}

} // namespace

AggregateFunction ApproxTopKFun::GetFunction() {
	using OP = ApproxTopKOperation;
	using VALUES = ApproxTopKSortKeys;
	AggregateFunction fun("approx_top_k", {}, LogicalType::LIST(LogicalType::ANY),
	                      AggregateFunction::StateSize<FrequentItems>,
	                      AggregateFunction::StateInitialize<FrequentItems, OP>, ApproxTopKUpdate<VALUES>,
	                      AggregateFunction::StateCombine<FrequentItems, OP>, ApproxTopKFinalize<VALUES>,
	                      ApproxTopKClusterUpdate<VALUES>, ApproxTopKBind);
	fun.GetSignature().AddParameter("val", LogicalTypeId::ANY).AddParameter("k", LogicalType::BIGINT);
	fun.SetStateExportCallbacks(ApproxTopKGetStateType, ApproxTopKExportState<VALUES>, ApproxTopKImportState<VALUES>);
	return fun;
}

} // namespace duckdb
