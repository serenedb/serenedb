#include "iresearch/planner/table_filter_state.hpp"
#include "iresearch/common/algorithm.hpp"
#include "iresearch/common/operator/comparison_operators.hpp"
#include "iresearch/common/type_util.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/common/vector_operations/selection_helpers.hpp"
#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/planner/expression/bound_between_expression.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_operator_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/planner/filter/table_filter_functions.hpp"
#include "iresearch/planner/filter/zonemap_checker.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/formats/column/filter_selection.hpp"

#include <absl/algorithm/container.h>
#include <bit>
#include <memory>
#include "iresearch/optimizer/expression_heuristics.hpp"
#include "iresearch/execution/adaptive_filter.hpp"
#include "iresearch/main/settings.hpp"

namespace duckdb {

class BooleanFilterCache final : public TableFilterCache {
public:
	BooleanFilterCache(const SelectionVector &selected, idx_t selected_count, idx_t count)
	    : matches(std::make_unique<bool[]>(count)), match_count(selected_count), value_count(count) {
		memset(matches.get(), 0, count * sizeof(bool));
		for (idx_t i = 0; i < selected_count; i++) {
			matches[selected.get_index(i)] = true;
		}
	}

	bool CanSkipAllInternal() const override {
		return match_count == 0;
	}

protected:
	std::optional<array_ptr<const bool>> GetPureMaskInternal() const override {
		return array_ptr<const bool>(matches.get(), value_count);
	}

	bool CanAcceptAllInternal() const override {
		return match_count == value_count;
	}

	void FilterConstantInternal(idx_t value_index, idx_t &count) override {
		if (count != 0 && !matches[value_index]) {
			count = 0;
		}
	}

	void FilterInternal(const SelectionVector &values, SelectionVector &sel, idx_t &count) override {
		if (count == 0 || match_count == value_count) {
			return;
		}
		if (result.Capacity() < count) {
			result.Initialize(count);
		}
		idx_t accepted = 0;
		if (!sel.IsSet()) {
			accepted = SelectionVector::SelectFromBoolean(matches.get(), &values, count,
			                                              array_ptr<sel_t>(result.data(), result.Capacity()));
		} else {
			for (idx_t i = 0; i < count; i++) {
				const auto row = sel.get_index(i);
				result.set_index(accepted, row);
				accepted += matches[values.get_index(row)];
			}
		}
		if (accepted != count) {
			sel.Initialize(result);
		}
		count = accepted;
	}

	void FilterRunsInternal(const SelectionVector &values, array_ptr<const idx_t>, SelectionVector &sel,
	                        idx_t &count) override {
		FilterInternal(values, sel, count);
	}

private:
	std::unique_ptr<bool[]> matches;
	idx_t match_count;
	idx_t value_count;
	SelectionVector result;
};

static std::unique_ptr<TableFilterCache> CreateBooleanCache(ExpressionFilterExecutor &executor, Vector &values,
                                                       idx_t count) {
	SelectionVector selected;
	auto selected_count = count;
	executor.FilterSelection(selected, values, count, selected_count);
	return std::make_unique<BooleanFilterCache>(selected, selected_count, count);
}

TableFilterState::~TableFilterState() {
	if (cache_identity) {
		cache_identity->valid = false;
	}
}

bool TableFilterCache::IsValidFor(const TableFilterState &state) const {
	return identity && identity->valid && identity == state.cache_identity;
}

bool TableFilterCache::CanSkipAll() const {
	return (!identity || identity->valid) && CanSkipAllInternal();
}

bool TableFilterCache::CanAcceptAll() const {
	return (!identity || identity->valid) && CanAcceptAllInternal();
}

std::optional<array_ptr<const bool>> TableFilterCache::GetPureMask() const {
	if (identity && !identity->valid) {
		throw InternalException("Filter cache outlived its filter state");
	}
	return GetPureMaskInternal();
}

void TableFilterCache::Filter(const SelectionVector &values, SelectionVector &sel, idx_t &count) {
	if (identity && !identity->valid) {
		throw InternalException("Filter cache outlived its filter state");
	}
	FilterInternal(values, sel, count);
}

void TableFilterCache::FilterConstant(idx_t value_index, idx_t &count) {
	if (identity && !identity->valid) {
		throw InternalException("Filter cache outlived its filter state");
	}
	FilterConstantInternal(value_index, count);
}

void TableFilterCache::FilterRuns(const SelectionVector &values, array_ptr<const idx_t> row_counts,
                                  SelectionVector &sel, idx_t &count) {
	if (identity && !identity->valid) {
		throw InternalException("Filter cache outlived its filter state");
	}
	FilterRunsInternal(values, row_counts, sel, count);
}

std::unique_ptr<TableFilterCache> ExpressionFilterExecutor::CreateCache(Vector &values, idx_t count) {
	throw InternalException("Filter executor does not support cached evaluation");
}

std::unique_ptr<TableFilterCache> TableFilterState::CreateCache(Vector &values, idx_t count) {
	D_ASSERT(can_cache);
	auto &state = Cast<ExpressionFilterState>();
	std::unique_ptr<TableFilterCache> result;
	if (state.can_cache_result) {
		SelectionVector selected;
		auto selected_count = count;
		irs::FilterSelection(selected, values, *this, count, selected_count);
		result = std::make_unique<BooleanFilterCache>(selected, selected_count, count);
	} else {
		result = state.fast_executor->CreateCache(values, count);
	}
	if (!cache_identity) {
		cache_identity = std::make_shared<TableFilterCacheIdentity>();
	}
	result->identity = cache_identity;
	return result;
}

struct FilterCacheProperties {
	bool safe = true;
	bool adaptive = false;
};

static FilterCacheProperties GetCacheProperties(const Expression &expression) {
	FilterCacheProperties result;
	if (expression.CanThrow() || expression.IsVolatile()) {
		result.safe = false;
		return result;
	}
	if (expression.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		auto &function = expression.Cast<BoundFunctionExpression>();
		const auto &name = function.Function().GetName();
		if (name == DynamicFilterScalarFun::NAME) {
			result.safe = false;
			return result;
		}
		if (name == SelectivityOptionalFilterScalarFun::NAME) {
			result.adaptive = true;
			auto child = ExpressionFilter::GetOptionalFilterChild(expression);
			if (child) {
				const auto properties = GetCacheProperties(*child);
				result.safe = properties.safe;
			}
		}
		if (name == BloomFilterScalarFun::NAME || name == PrefixRangeScalarFun::NAME) {
			if (!function.BindInfo()) {
				result.safe = false;
				return result;
			}
			if (name == BloomFilterScalarFun::NAME) {
				auto &data = function.BindInfo()->Cast<BloomFilterFunctionData>();
				result.safe = data.filter && data.filter->IsSealed() && data.filter->IsPublished();
				result.adaptive = data.n_vectors_to_check != 0;
			} else {
				auto &data = function.BindInfo()->Cast<PrefixRangeFunctionData>();
				result.safe = data.filter && data.filter->IsInitialized() && data.filter->IsPublished();
				result.adaptive = data.n_vectors_to_check != 0;
			}
		}
	}
	ExpressionIterator::EnumerateChildren(expression, [&](const Expression &child) {
		const auto properties = GetCacheProperties(child);
		result.safe = result.safe && properties.safe;
		result.adaptive = result.adaptive || properties.adaptive;
	});
	return result;
}

static std::unique_ptr<ExpressionFilterExecutor> TryCreateFastExecutor(const Expression &expression,
                                                                  bool inside_selectivity_optional,
                                                                  FilterReorder reorder);

static void InitializeExecutor(ClientContext &context, const Expression &expression, ExpressionFilterState &state) {
	state.executor = std::make_unique<ExpressionExecutor>(context);
	state.executor->AddExpression(expression);
}

ExpressionFilterState::ExpressionFilterState(ClientContext &context, const Expression &expression) {
	can_throw = expression.CanThrow();
	fast_executor = ExpressionFilterExecutor::TryCreate(expression, Settings::Get<FilterReorderSetting>(context));
	zonemap_checker = ZonemapChecker::Compile(expression);
	InitializeExecutor(context, expression, *this);
	const auto properties = GetCacheProperties(expression);
	can_cache_result = properties.safe && !properties.adaptive;
	can_cache = properties.safe && (can_cache_result || (fast_executor && fast_executor->CanCache()));
}

ExpressionFilterState::~ExpressionFilterState() {
}

bool ExpressionFilterExecutor::FilterValue(const_data_ptr_t value, bool valid) {
	throw InternalException("FilterValue called on a filter executor that does not filter single values");
}

void ExpressionFilterExecutor::FilterMask(Vector &vector, idx_t count, uint64_t *mask) {
	throw InternalException("FilterMask called on a filter executor that does not filter masks");
}

static constexpr idx_t MASK_WORDS = ValidityMask::STANDARD_ENTRY_COUNT;

static idx_t CountRows(const uint64_t *mask, idx_t count) {
	const auto words = (count + 63) / 64;
	idx_t rows = 0;
	for (idx_t w = 0; w < words; w++) {
		rows += UnsafeNumericCast<idx_t>(std::popcount(mask[w]));
	}
	return rows;
}

static idx_t MaskToSelection(const uint64_t *mask, idx_t count, SelectionVector &sel) {
	const auto rows = CountRows(mask, count);
	if (rows != count) {
		sel.SelectMask(mask, count);
	}
	return rows;
}

template <class CHILD, class FILTER>
static void FilterConjunction(AdaptiveFilter &adaptive_filter, std::vector<std::unique_ptr<CHILD>> &children, idx_t &count,
                              FILTER filter, bool adapt = true) {
	if (count == 0) {
		return;
	}
	auto state = adapt ? adaptive_filter.BeginFilter() : AdaptiveFilterState();
	for (auto child_idx : adaptive_filter.GetPermutation()) {
		filter(*children[child_idx]);
		if (count == 0) {
			break;
		}
	}
	if (adapt) {
		adaptive_filter.EndFilter(state);
	}
}

class ConjunctionAndFilterExecutor final : public ExpressionFilterExecutor {
public:
	ConjunctionAndFilterExecutor(const Expression &expression, FilterReorder reorder,
	                             std::vector<std::unique_ptr<ExpressionFilterExecutor>> children_p)
	    : children(std::move(children_p)),
	      adaptive_filter(expression, expression.CanThrow() ? FilterReorder::NEVER : reorder),
	      filters_values(AllChildrenFilterValues(children)), filters_masks(AllChildrenFilterMasks(children)) {
	}

	explicit ConjunctionAndFilterExecutor(std::vector<std::unique_ptr<ExpressionFilterExecutor>> children_p)
	    : children(std::move(children_p)), adaptive_filter(children.size()),
	      filters_values(AllChildrenFilterValues(children)), filters_masks(AllChildrenFilterMasks(children)) {
	}

	bool CanCache() const override {
		for (const auto &child : children) {
			if (!child->CanCache()) {
				return false;
			}
		}
		return true;
	}
	std::unique_ptr<TableFilterCache> CreateCache(Vector &values, idx_t count) override;

	idx_t FilterSelection(SelectionVector &sel, Vector &vector, idx_t scan_count,
	                      idx_t &approved_tuple_count) override {
		if (approved_tuple_count == 0) {
			return 0;
		}
		const auto state = adaptive_filter.BeginFilter();
		const auto &permutation = adaptive_filter.GetPermutation();
		idx_t child = 0;
		if (filters_masks && !sel.IsSet() && vector.GetVectorType() == VectorType::FLAT_VECTOR &&
		    approved_tuple_count <= STANDARD_VECTOR_SIZE) {
			uint64_t mask[MASK_WORDS];
			std::fill_n(mask, (approved_tuple_count + 63) / 64, ~uint64_t(0));
			auto rows = approved_tuple_count;
			for (; child < children.size() && rows * MASKED_SHARE >= approved_tuple_count; child++) {
				children[permutation[child]]->FilterMask(vector, approved_tuple_count, mask);
				rows = CountRows(mask, approved_tuple_count);
			}
			if (rows != approved_tuple_count) {
				if (!result_sel.IsSet()) {
					result_sel.Initialize(STANDARD_VECTOR_SIZE);
				}
				result_sel.SelectMask(mask, approved_tuple_count);
				sel.Initialize(result_sel);
				approved_tuple_count = rows;
			}
		}
		for (; child < children.size() && approved_tuple_count != 0; child++) {
			children[permutation[child]]->FilterSelection(sel, vector, scan_count, approved_tuple_count);
		}
		adaptive_filter.EndFilter(state);
		return approved_tuple_count;
	}

	bool FiltersMasks() const override {
		return filters_masks;
	}

	void FilterMask(Vector &vector, idx_t count, uint64_t *mask) override {
		for (auto &child : children) {
			child->FilterMask(vector, count, mask);
		}
	}

	bool FiltersValues() const override {
		return filters_values;
	}

	bool FilterValue(const_data_ptr_t value, bool valid) override {
		for (auto &child : children) {
			if (!child->FilterValue(value, valid)) {
				return false;
			}
		}
		return true;
	}

private:
	static constexpr idx_t MASKED_SHARE = 4;

	static bool AllChildrenFilterValues(const std::vector<std::unique_ptr<ExpressionFilterExecutor>> &children) {
		return absl::c_all_of(children, [](const auto &child) { return child->FiltersValues(); });
	}
	static bool AllChildrenFilterMasks(const std::vector<std::unique_ptr<ExpressionFilterExecutor>> &children) {
		return absl::c_all_of(children, [](const auto &child) { return child->FiltersMasks(); });
	}

	std::vector<std::unique_ptr<ExpressionFilterExecutor>> children;
	AdaptiveFilter adaptive_filter;
	SelectionVector result_sel;
	bool filters_values;
	bool filters_masks;
};

class OptionalFilterExecutor final : public ExpressionFilterExecutor {
public:
	bool CanCache() const override {
		return true;
	}
	std::unique_ptr<TableFilterCache> CreateCache(Vector &values, idx_t count) override {
		return CreateBooleanCache(*this, values, count);
	}
	idx_t FilterSelection(SelectionVector &sel, Vector &vector, idx_t scan_count,
	                      idx_t &approved_tuple_count) override {
		return approved_tuple_count;
	}

	bool FiltersValues() const override {
		return true;
	}

	bool FilterValue(const_data_ptr_t value, bool valid) override {
		return true;
	}
};

template <class T, class FUNC>
static auto DispatchComparison(ExpressionType comparison, FUNC &func) {
	switch (comparison) {
	case ExpressionType::COMPARE_EQUAL:
		return func.template operator()<T, Equals>();
	case ExpressionType::COMPARE_NOTEQUAL:
		return func.template operator()<T, NotEquals>();
	case ExpressionType::COMPARE_GREATERTHAN:
		return func.template operator()<T, GreaterThan>();
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return func.template operator()<T, GreaterThanEquals>();
	case ExpressionType::COMPARE_LESSTHAN:
		return func.template operator()<T, LessThan>();
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return func.template operator()<T, LessThanEquals>();
	default:
		throw InternalException("Unsupported comparison type for comparison filter executor");
	}
}

template <bool STRINGS = true, class FUNC>
static auto DispatchComparison(PhysicalType type, ExpressionType comparison, FUNC &&func) {
	return VisitPhysicalType<STRINGS>(type, [&]<class T>() { return DispatchComparison<T>(comparison, func); });
}

struct InlineComparison {
	template <class T>
	static constexpr bool IS_WIDE = std::is_same_v<T, hugeint_t> || std::is_same_v<T, uhugeint_t>;

	template <class T>
	static constexpr bool COMPARES_ANY_BITS = std::is_arithmetic_v<T> || IS_WIDE<T>;

	template <class T>
	static bool EqualsInline(const T &left, const T &right) {
		if constexpr (IS_WIDE<T>) {
			return ((left.lower ^ right.lower) | (uint64_t(left.upper) ^ uint64_t(right.upper))) == 0;
		} else {
			return (left == right) | ((left != left) & (right != right));
		}
	}

	template <class T>
	static bool GreaterThanInline(const T &left, const T &right) {
		if constexpr (IS_WIDE<T>) {
			return (left.upper > right.upper) | ((left.upper == right.upper) & (left.lower > right.lower));
		} else {
			return (right == right) & ((left != left) | (left > right));
		}
	}

	template <class T>
	static bool GreaterThanEqualsInline(const T &left, const T &right) {
		if constexpr (IS_WIDE<T>) {
			return (left.upper > right.upper) | ((left.upper == right.upper) & (left.lower >= right.lower));
		} else {
			return !GreaterThanInline(right, left);
		}
	}

	template <class T, class OP>
	static bool CompareInline(const T &left, const T &right) {
		if constexpr (!IS_WIDE<T> && !std::is_floating_point_v<T>) {
			return OP::Operation(left, right);
		} else if constexpr (std::is_same_v<OP, Equals>) {
			return EqualsInline(left, right);
		} else if constexpr (std::is_same_v<OP, NotEquals>) {
			return !EqualsInline(left, right);
		} else if constexpr (std::is_same_v<OP, GreaterThan>) {
			return GreaterThanInline(left, right);
		} else if constexpr (std::is_same_v<OP, GreaterThanEquals>) {
			return GreaterThanEqualsInline(left, right);
		} else if constexpr (std::is_same_v<OP, LessThan>) {
			return GreaterThanInline(right, left);
		} else {
			static_assert(std::is_same_v<OP, LessThanEquals>);
			return GreaterThanEqualsInline(right, left);
		}
	}
};

class ConjunctionOrFilterExecutor final : public ExpressionFilterExecutor {
public:
	explicit ConjunctionOrFilterExecutor(std::vector<std::unique_ptr<ExpressionFilterExecutor>> children_p)
	    : children(std::move(children_p)), input_sel(STANDARD_VECTOR_SIZE), child_input(STANDARD_VECTOR_SIZE),
	      result_sel(STANDARD_VECTOR_SIZE), merge_sel(STANDARD_VECTOR_SIZE) {
	}

	idx_t FilterSelection(SelectionVector &sel, Vector &vector, idx_t scan_count,
	                      idx_t &approved_tuple_count) override {
		if (approved_tuple_count == 0) {
			return 0;
		}
		if (approved_tuple_count > input_sel.Capacity()) {
			input_sel.Initialize(approved_tuple_count);
			child_input.Initialize(approved_tuple_count);
			result_sel.Initialize(approved_tuple_count);
			merge_sel.Initialize(approved_tuple_count);
		}
		const auto has_selection = sel.IsSet();
		if (has_selection) {
			for (idx_t i = 0; i < approved_tuple_count; i++) {
				input_sel.set_index(i, sel.get_index(i));
			}
		}
		idx_t result_count = 0;
		for (auto &child : children) {
			SelectionVector child_sel;
			if (has_selection) {
				for (idx_t i = 0; i < approved_tuple_count; i++) {
					child_input.set_index(i, input_sel.get_index(i));
				}
				child_sel.Initialize(child_input);
			}
			auto child_count = approved_tuple_count;
			child->FilterSelection(child_sel, vector, scan_count, child_count);
			if (child_count == approved_tuple_count) {
				if (has_selection) {
					sel.Initialize(input_sel);
				}
				return approved_tuple_count;
			}
			// Scan filters preserve ordered selections; merge without repeating overlapping matches.
			idx_t left = 0;
			idx_t right = 0;
			idx_t merged_count = 0;
			while (left < result_count || right < child_count) {
				auto left_index = left < result_count ? result_sel.get_index(left) : scan_count;
				auto right_index = right < child_count ? child_sel.get_index(right) : scan_count;
				auto index = MinValue(left_index, right_index);
				merge_sel.set_index(merged_count++, index);
				left += left_index == index;
				right += right_index == index;
			}
			std::swap(result_sel, merge_sel);
			result_count = merged_count;
		}
		sel.Initialize(result_sel);
		approved_tuple_count = result_count;
		return result_count;
	}

private:
	std::vector<std::unique_ptr<ExpressionFilterExecutor>> children;
	SelectionVector input_sel;
	SelectionVector child_input;
	SelectionVector result_sel;
	SelectionVector merge_sel;
};

class ComparisonFilterExecutor final : public ExpressionFilterExecutor {
public:
	bool CanCache() const override {
		return true;
	}
	std::unique_ptr<TableFilterCache> CreateCache(Vector &values, idx_t count) override {
		return CreateBooleanCache(*this, values, count);
	}
	ComparisonFilterExecutor(ExpressionType comparison_type_p, Value constant_p)
	    : comparison_type(comparison_type_p), constant(std::move(constant_p)),
	      compare_value(
	          DispatchComparison(constant.type().InternalType(), comparison_type,
	                             []<class T, class OP>() -> compare_value_t { return CompareValue<T, OP>; })) {
	}

	bool FiltersValues() const override {
		return true;
	}

	bool FilterValue(const_data_ptr_t value, bool valid) override {
		return valid && !constant.IsNull() && compare_value(value, constant);
	}

	void SetConstant(Value constant_p) {
		D_ASSERT(constant_p.type() == constant.type());
		constant = std::move(constant_p);
	}

	idx_t FilterSelection(SelectionVector &sel, Vector &vector, idx_t scan_count,
	                      idx_t &approved_tuple_count) override {
		(void)scan_count;
		if (approved_tuple_count == 0) {
			return 0;
		}
		PrepareCapacity(approved_tuple_count);
		const auto before_count = approved_tuple_count;
		if (constant.IsNull()) {
			approved_tuple_count = 0;
		} else if (!sel.IsSet() && vector.GetVectorType() == VectorType::FLAT_VECTOR &&
		           approved_tuple_count <= STANDARD_VECTOR_SIZE) {
			uint64_t mask[MASK_WORDS];
			std::fill_n(mask, (approved_tuple_count + 63) / 64, ~uint64_t(0));
			DispatchComparison(constant.type().InternalType(), comparison_type,
			                   [&]<class T, class OP>() { MaskFlat<T, OP>(vector, approved_tuple_count, mask); });
			approved_tuple_count = MaskToSelection(mask, approved_tuple_count, result_sel);
		} else {
			UnifiedVectorFormat vdata;
			vector.ToUnifiedFormat(vdata);
			auto &current_sel = sel.IsSet() ? sel : *FlatVector::IncrementalSelectionVector();
			approved_tuple_count =
			    DispatchComparison(constant.type().InternalType(), comparison_type, [&]<class T, class OP>() {
				    const auto predicate = constant.GetValueUnsafe<T>();
				    if (vdata.validity.CannotHaveNull()) {
					    return TemplatedSelect<T, OP, false>(vdata, predicate, current_sel, approved_tuple_count);
				    }
				    return TemplatedSelect<T, OP, true>(vdata, predicate, current_sel, approved_tuple_count);
			    });
		}
		if (approved_tuple_count != before_count) {
			sel.Initialize(result_sel);
		}
		return approved_tuple_count;
	}

	bool FiltersMasks() const override {
		return !constant.IsNull() && TypeIsConstantSize(constant.type().InternalType());
	}

	void FilterMask(Vector &vector, idx_t count, uint64_t *mask) override {
		D_ASSERT(vector.GetVectorType() == VectorType::FLAT_VECTOR && FiltersMasks());
		DispatchComparison<false>(constant.type().InternalType(), comparison_type,
		                          [&]<class T, class OP>() { MaskFlat<T, OP>(vector, count, mask); });
	}

private:
	template <class T, class OP>
	void MaskFlat(const Vector &vector, idx_t count, uint64_t *mask) const {
		using STORED = std::conditional_t<std::is_same_v<T, bool>, uint8_t, T>;
		const auto data = FlatVector::GetData<STORED>(vector);
		const auto validity = FlatVector::Validity(vector).GetData();
		const auto predicate = constant.GetValueUnsafe<T>();
		for (idx_t first = 0; first < count; first += 64) {
			const auto rows = MinValue<idx_t>(64, count - first);
			const auto in_rows = rows == 64 ? ~uint64_t(0) : (uint64_t(1) << rows) - 1;
			const auto valid = validity ? validity[first / 64] & in_rows : in_rows;
			const auto dense = rows == 64 && (InlineComparison::COMPARES_ANY_BITS<T> || valid == in_rows);
			uint64_t bits = 0;
			if (dense) {
				for (idx_t j = 0; j < 64; j++) {
					bits |= uint64_t(InlineComparison::CompareInline<T, OP>(static_cast<T>(data[first + j]), predicate))
					        << j;
				}
				bits &= valid;
			} else {
				for (auto rest = valid; rest != 0; rest &= rest - 1) {
					const auto j = std::countr_zero(rest);
					bits |= uint64_t(InlineComparison::CompareInline<T, OP>(static_cast<T>(data[first + j]), predicate))
					        << j;
				}
			}
			mask[first / 64] &= bits;
		}
	}

	template <class T, class OP, bool CAN_HAVE_NULL>
	idx_t TemplatedSelect(const UnifiedVectorFormat &vdata, T predicate, const SelectionVector &sel,
	                      idx_t approved_tuple_count) {
		auto data = UnifiedVectorFormat::GetData<T>(vdata);
		auto &mask = vdata.validity;
		idx_t result_count = 0;
		idx_t i = 0;
		if constexpr (UseBooleanSelectionBatch<T>() && !CAN_HAVE_NULL) {
			if (!sel.IsSet() && !vdata.sel->IsSet()) {
				array_ptr<sel_t> output(result_sel.data(), result_sel.Capacity());
				for (; i + 64 <= approved_tuple_count; i += 64) {
					bool matches[64];
					for (idx_t j = 0; j < 64; j++) {
						matches[j] = OP::Operation(data[i + j], predicate);
					}
					auto destination = output.SubArray(result_count, 64);
					result_count += SelectionVector::SelectFromBoolean(matches, nullptr, 64, destination, {}, i);
				}
			}
		}
		for (; i < approved_tuple_count; i++) {
			auto idx = sel.get_index(i);
			auto vector_idx = vdata.sel->get_index(idx);
			bool comparison_result =
			    (!CAN_HAVE_NULL || mask.RowIsValid(vector_idx)) && OP::Operation(data[vector_idx], predicate);
			result_sel.set_index(result_count, idx);
			result_count += comparison_result;
		}
		return result_count;
	}

	void PrepareCapacity(idx_t count) {
		if (current_capacity >= count) {
			return;
		}
		current_capacity = AlignValue<idx_t, 8>(count);
		result_sel.Initialize(current_capacity);
	}

	using compare_value_t = bool (*)(const_data_ptr_t value, const Value &constant);

	template <class T, class OP>
	static bool CompareValue(const_data_ptr_t value, const Value &constant) {
		return OP::Operation(Load<T>(value), constant.GetValueUnsafe<T>());
	}

	ExpressionType comparison_type;
	Value constant;
	SelectionVector result_sel;
	idx_t current_capacity = 0;
	compare_value_t compare_value;
};

class DynamicFilterExecutor final : public ExpressionFilterExecutor {
public:
	DynamicFilterExecutor(std::shared_ptr<DynamicFilterData> filter_data_p, LogicalType column_type_p)
	    : filter_data(std::move(filter_data_p)), column_type(std::move(column_type_p)) {
	}

	idx_t FilterSelection(SelectionVector &sel, Vector &vector, idx_t scan_count,
	                      idx_t &approved_tuple_count) override {
		Refresh();
		if (!comparison) {
			return approved_tuple_count;
		}
		return comparison->FilterSelection(sel, vector, scan_count, approved_tuple_count);
	}

	bool FiltersValues() const override {
		return true;
	}

	bool FilterValue(const_data_ptr_t value, bool valid) override {
		Refresh();
		return !comparison || comparison->FilterValue(value, valid);
	}

private:
	void Refresh() {
		if (filter_data->version.load(std::memory_order_acquire) == version) {
			return;
		}
		Value constant;
		{
			absl::ReaderMutexLock guard(filter_data->lock);
			constant = filter_data->constant;
			version = filter_data->version.load(std::memory_order_relaxed);
		}
		if (version == 0 || constant.type() != column_type) {
			comparison.reset();
		} else if (comparison) {
			comparison->SetConstant(std::move(constant));
		} else {
			comparison = std::make_unique<ComparisonFilterExecutor>(filter_data->comparison_type, std::move(constant));
		}
	}

	std::shared_ptr<DynamicFilterData> filter_data;
	LogicalType column_type;
	idx_t version = 0;
	std::unique_ptr<ComparisonFilterExecutor> comparison;
};

template <class T>
class InFilterExecutor final : public ExpressionFilterExecutor {
public:
	explicit InFilterExecutor(std::vector<Value> literals_p) : literals(std::move(literals_p)) {
		constants.reserve(literals.size());
		for (const auto &literal : literals) {
			constants.push_back(literal.GetValueUnsafe<T>());
		}
	}

	idx_t FilterSelection(SelectionVector &sel, Vector &vector, idx_t scan_count,
	                      idx_t &approved_tuple_count) override {
		(void)scan_count;
		if (approved_tuple_count == 0) {
			return 0;
		}
		PrepareCapacity(approved_tuple_count);
		const auto before_count = approved_tuple_count;
		if (!sel.IsSet() && vector.GetVectorType() == VectorType::FLAT_VECTOR &&
		    approved_tuple_count <= STANDARD_VECTOR_SIZE) {
			uint64_t mask[MASK_WORDS];
			std::fill_n(mask, (approved_tuple_count + 63) / 64, ~uint64_t(0));
			MaskFlat(vector, approved_tuple_count, mask);
			approved_tuple_count = MaskToSelection(mask, approved_tuple_count, result_sel);
		} else if (vector.GetVectorType() == VectorType::DICTIONARY_VECTOR &&
		           PrepareVerdicts(vector, approved_tuple_count)) {
			auto &current_sel = sel.IsSet() ? sel : *FlatVector::IncrementalSelectionVector();
			approved_tuple_count =
			    SelectByVerdicts(DictionaryVector::SelVector(vector), current_sel, approved_tuple_count);
		} else {
			UnifiedVectorFormat vdata;
			vector.ToUnifiedFormat(vdata);
			auto &current_sel = sel.IsSet() ? sel : *FlatVector::IncrementalSelectionVector();
			approved_tuple_count = vdata.validity.CannotHaveNull()
			                           ? Select<false>(vdata, current_sel, approved_tuple_count)
			                           : Select<true>(vdata, current_sel, approved_tuple_count);
		}
		if (approved_tuple_count != before_count) {
			sel.Initialize(result_sel);
		}
		return approved_tuple_count;
	}

	bool CanCache() const override {
		return true;
	}
	std::unique_ptr<TableFilterCache> CreateCache(Vector &values, idx_t count) override {
		return CreateBooleanCache(*this, values, count);
	}

	bool FiltersMasks() const override {
		return !std::is_same_v<T, string_t>;
	}

	void FilterMask(Vector &vector, idx_t count, uint64_t *mask) override {
		D_ASSERT(vector.GetVectorType() == VectorType::FLAT_VECTOR && FiltersMasks());
		MaskFlat(vector, count, mask);
	}

	bool FiltersValues() const override {
		return true;
	}

	bool FilterValue(const_data_ptr_t value, bool valid) override {
		return valid && Contains(Load<T>(value));
	}

private:
	bool Contains(const T &value) const {
		bool match = false;
		for (const auto &constant : constants) {
			match |= InlineComparison::CompareInline<T, Equals>(value, constant);
		}
		return match;
	}

	void MaskFlat(const Vector &vector, idx_t count, uint64_t *mask) const {
		using STORED = std::conditional_t<std::is_same_v<T, bool>, uint8_t, T>;
		const auto data = FlatVector::GetData<STORED>(vector);
		const auto validity = FlatVector::Validity(vector).GetData();
		for (idx_t first = 0; first < count; first += 64) {
			const auto rows = MinValue<idx_t>(64, count - first);
			const auto in_rows = rows == 64 ? ~uint64_t(0) : (uint64_t(1) << rows) - 1;
			const auto valid = validity ? validity[first / 64] & in_rows : in_rows;
			const auto dense = rows == 64 && (InlineComparison::COMPARES_ANY_BITS<T> || valid == in_rows);
			uint64_t bits = 0;
			if (dense) {
				for (const auto &constant : constants) {
					for (idx_t j = 0; j < 64; j++) {
						bits |= uint64_t(InlineComparison::CompareInline<T, Equals>(static_cast<T>(data[first + j]),
						                                                            constant))
						        << j;
					}
				}
				bits &= valid;
			} else {
				for (auto rest = valid; rest != 0; rest &= rest - 1) {
					const auto j = std::countr_zero(rest);
					bits |= uint64_t(Contains(static_cast<T>(data[first + j]))) << j;
				}
			}
			mask[first / 64] &= bits;
		}
	}

	template <bool CAN_HAVE_NULL>
	idx_t Select(const UnifiedVectorFormat &vdata, const SelectionVector &sel, idx_t approved_tuple_count) {
		const auto data = UnifiedVectorFormat::GetData<T>(vdata);
		idx_t result_count = 0;
		for (idx_t i = 0; i < approved_tuple_count; i++) {
			const auto idx = sel.get_index(i);
			const auto vector_idx = vdata.sel->get_index(idx);
			result_sel.set_index(result_count, idx);
			result_count += (!CAN_HAVE_NULL || vdata.validity.RowIsValid(vector_idx)) && Contains(data[vector_idx]);
		}
		return result_count;
	}

	bool PrepareVerdicts(const Vector &vector, idx_t approved_tuple_count) {
		const auto entries = DictionaryVector::DictionarySize(vector);
		const auto &id = DictionaryVector::DictionaryId(vector);
		if (!entries.IsValid() || id.empty()) {
			return false;
		}
		if (id == verdicts_id) {
			return true;
		}
		const auto count = entries.GetIndex();
		if (count > MAX_VERDICT_ENTRIES ||
		    (count > STANDARD_VECTOR_SIZE && approved_tuple_count * 2 <= STANDARD_VECTOR_SIZE)) {
			return false;
		}
		auto &dictionary = DictionaryVector::Child(vector);
		D_ASSERT(dictionary.GetVectorType() == VectorType::FLAT_VECTOR);
		using STORED = std::conditional_t<std::is_same_v<T, bool>, uint8_t, T>;
		const auto data = FlatVector::GetData<STORED>(dictionary);
		const auto &validity = FlatVector::Validity(dictionary);
		verdicts.resize(count);
		for (idx_t entry = 0; entry < count; entry++) {
			verdicts[entry] = validity.RowIsValid(entry) && Contains(static_cast<T>(data[entry]));
		}
		verdicts_id = id;
		return true;
	}

	idx_t SelectByVerdicts(const SelectionVector &dictionary_sel, const SelectionVector &sel,
	                       idx_t approved_tuple_count) {
		const auto accepted = verdicts.data();
		idx_t result_count = 0;
		for (idx_t i = 0; i < approved_tuple_count; i++) {
			const auto idx = sel.get_index(i);
			result_sel.set_index(result_count, idx);
			result_count += accepted[dictionary_sel.get_index(idx)];
		}
		return result_count;
	}

	void PrepareCapacity(idx_t count) {
		if (current_capacity >= count) {
			return;
		}
		current_capacity = AlignValue<idx_t, 8>(count);
		result_sel.Initialize(current_capacity);
	}

	static constexpr idx_t MAX_VERDICT_ENTRIES = 200000;

	std::vector<Value> literals;
	std::vector<T> constants;
	SelectionVector result_sel;
	idx_t current_capacity = 0;
	std::string verdicts_id;
	std::vector<uint8_t> verdicts;
};

template <bool IS_NULL>
class NullFilterExecutor final : public ExpressionFilterExecutor {
public:
	idx_t FilterSelection(SelectionVector &sel, Vector &vector, idx_t scan_count,
	                      idx_t &approved_tuple_count) override {
		if (current_capacity < approved_tuple_count) {
			result_sel.Initialize(approved_tuple_count);
			current_capacity = approved_tuple_count;
		}
		UnifiedVectorFormat vdata;
		vector.ToUnifiedFormat(vdata);
		if (vdata.validity.CannotHaveNull()) {
			if (IS_NULL) {
				approved_tuple_count = 0;
				sel.Initialize(result_sel);
			}
			return approved_tuple_count;
		}
		auto &current_sel = sel.IsSet() ? sel : *FlatVector::IncrementalSelectionVector();
		idx_t result_count = 0;
		for (idx_t i = 0; i < approved_tuple_count; i++) {
			const auto idx = current_sel.get_index(i);
			result_sel.set_index(result_count, idx);
			result_count += vdata.validity.RowIsValid(vdata.sel->get_index(idx)) != IS_NULL;
		}
		if (result_count != approved_tuple_count) {
			sel.Initialize(result_sel);
			approved_tuple_count = result_count;
		}
		return approved_tuple_count;
	}

	bool FiltersValues() const override {
		return true;
	}

	bool FilterValue(const_data_ptr_t value, bool valid) override {
		return valid != IS_NULL;
	}

private:
	SelectionVector result_sel;
	idx_t current_capacity = 0;
};

static bool KeepOptionalSelection(const SelectivityOptionalFilterState::SelectivityStats &stats, idx_t accepted,
                                  idx_t processed) {
	return static_cast<double>(accepted) < static_cast<double>(processed) * stats.selectivity_threshold;
}

class SelectivityOptionalFilterExecutor final : public ExpressionFilterExecutor {
public:
	SelectivityOptionalFilterExecutor(std::unique_ptr<ExpressionFilterExecutor> child_p, idx_t n_vectors_to_check,
	                                  float selectivity_threshold)
	    : child(std::move(child_p)), stats(n_vectors_to_check, selectivity_threshold) {
	}

	bool CanCache() const override {
		return child && child->CanCache();
	}
	std::unique_ptr<TableFilterCache> CreateCache(Vector &values, idx_t count) override;

	idx_t FilterSelection(SelectionVector &sel, Vector &vector, idx_t scan_count,
	                      idx_t &approved_tuple_count) override {
		if (approved_tuple_count == 0) {
			return 0;
		}
		if (!child) {
			return approved_tuple_count;
		}
		if (!stats.IsActive()) {
			stats.Update(0, 0);
			return approved_tuple_count;
		}
		const auto before_count = approved_tuple_count;
		const auto had_selection = sel.IsSet();
		child->FilterSelection(sel, vector, scan_count, approved_tuple_count);
		stats.Update(approved_tuple_count, before_count);
		if (!had_selection && !KeepOptionalSelection(stats, approved_tuple_count, before_count)) {
			sel = SelectionVector();
			approved_tuple_count = before_count;
		}
		return approved_tuple_count;
	}

	bool FiltersValues() const override {
		return !child || child->FiltersValues();
	}

	bool FilterValue(const_data_ptr_t value, bool valid) override {
		return !child || child->FilterValue(value, valid);
	}

private:
	std::unique_ptr<ExpressionFilterExecutor> child;
	SelectivityOptionalFilterState::SelectivityStats stats;
};

class ConjunctionFilterCache final : public TableFilterCache {
public:
	ConjunctionFilterCache(std::vector<std::unique_ptr<TableFilterCache>> children_p, AdaptiveFilter &adaptive_filter_p)
	    : children(std::move(children_p)), adaptive_filter(adaptive_filter_p) {
	}

protected:
	bool CanAcceptAllInternal() const override {
		for (const auto &child : children) {
			if (!child->CanAcceptAll()) {
				return false;
			}
		}
		return true;
	}

	void FilterConstantInternal(idx_t value_index, idx_t &count) override {
		// A cached constant only requires a mask lookup per child.
		FilterConjunction(
		    adaptive_filter.get(), children, count,
		    [&](TableFilterCache &child) { child.FilterConstant(value_index, count); }, false);
	}

	void FilterInternal(const SelectionVector &values, SelectionVector &sel, idx_t &count) override {
		FilterConjunction(
		    adaptive_filter.get(), children, count, [&](TableFilterCache &child) { child.Filter(values, sel, count); },
		    !CanAcceptAllInternal());
	}

	void FilterRunsInternal(const SelectionVector &values, array_ptr<const idx_t> row_counts, SelectionVector &sel,
	                        idx_t &count) override {
		FilterConjunction(
		    adaptive_filter.get(), children, count,
		    [&](TableFilterCache &child) { child.FilterRuns(values, row_counts, sel, count); },
		    !CanAcceptAllInternal());
	}

private:
	std::vector<std::unique_ptr<TableFilterCache>> children;
	std::reference_wrapper<AdaptiveFilter> adaptive_filter;
};

static idx_t CountRunRows(array_ptr<const idx_t> row_counts, const SelectionVector &sel, idx_t count) {
	idx_t rows = 0;
	for (idx_t i = 0; i < count; i++) {
		rows += row_counts[sel.get_index(i)];
	}
	return rows;
}

class OptionalFilterCache final : public TableFilterCache {
public:
	OptionalFilterCache(std::unique_ptr<TableFilterCache> child_p, SelectivityOptionalFilterState::SelectivityStats &stats_p)
	    : child(std::move(child_p)), stats(stats_p) {
	}

protected:
	bool CanAcceptAllInternal() const override {
		return !stats.get().IsActive() || child->CanAcceptAll();
	}

	void FilterConstantInternal(idx_t value_index, idx_t &count) override {
		if (count == 0) {
			return;
		}
		if (!stats.get().IsActive()) {
			stats.get().Update(0, 0);
			return;
		}
		const auto before_count = count;
		child->FilterConstant(value_index, count);
		stats.get().Update(count, before_count);
		if (!KeepOptionalSelection(stats.get(), count, before_count)) {
			count = before_count;
		}
	}

	void FilterInternal(const SelectionVector &values, SelectionVector &sel, idx_t &count) override {
		if (count == 0) {
			return;
		}
		if (!stats.get().IsActive()) {
			stats.get().Update(0, 0);
			return;
		}
		const auto before_count = count;
		const auto had_selection = sel.IsSet();
		child->Filter(values, sel, count);
		stats.get().Update(count, before_count);
		if (!had_selection && !KeepOptionalSelection(stats.get(), count, before_count)) {
			sel = SelectionVector();
			count = before_count;
		}
	}

	void FilterRunsInternal(const SelectionVector &values, array_ptr<const idx_t> row_counts, SelectionVector &sel,
	                        idx_t &count) override {
		if (!stats.get().IsActive()) {
			for (idx_t i = 0; i < count; i++) {
				if (row_counts[sel.get_index(i)] != 0) {
					stats.get().Update(0, 0);
					break;
				}
			}
			return;
		}
		const auto before_rows = CountRunRows(row_counts, sel, count);
		if (before_rows == 0) {
			return;
		}
		const auto before_count = count;
		const auto had_selection = sel.IsSet();
		child->FilterRuns(values, row_counts, sel, count);
		const auto accepted_rows = count == before_count ? before_rows : CountRunRows(row_counts, sel, count);
		stats.get().Update(accepted_rows, before_rows);
		if (!had_selection && !KeepOptionalSelection(stats.get(), accepted_rows, before_rows)) {
			sel = SelectionVector();
			count = before_count;
		}
	}

private:
	std::unique_ptr<TableFilterCache> child;
	std::reference_wrapper<SelectivityOptionalFilterState::SelectivityStats> stats;
};

std::unique_ptr<TableFilterCache> ConjunctionAndFilterExecutor::CreateCache(Vector &values, idx_t count) {
	std::vector<std::unique_ptr<TableFilterCache>> caches;
	for (auto &child : children) {
		caches.push_back(child->CreateCache(values, count));
	}
	return std::make_unique<ConjunctionFilterCache>(std::move(caches), adaptive_filter);
}

std::unique_ptr<TableFilterCache> SelectivityOptionalFilterExecutor::CreateCache(Vector &values, idx_t count) {
	return std::make_unique<OptionalFilterCache>(child->CreateCache(values, count), stats);
}

class BloomFilterExecutor final : public ExpressionFilterExecutor {
public:
	BloomFilterExecutor(const BloomFilterFunctionData &data, bool inside_selectivity_optional)
	    : filter(data.filter), filters_null_values(data.filters_null_values), hashes(LogicalType::HASH) {
		if (!inside_selectivity_optional && data.n_vectors_to_check != 0) {
			stats = std::make_unique<SelectivityOptionalFilterState::SelectivityStats>(data.n_vectors_to_check,
			                                                                    data.selectivity_threshold);
		}
	}

	bool CanCache() const override {
		return !stats && filter && filter->IsSealed() && filter->IsPublished();
	}
	std::unique_ptr<TableFilterCache> CreateCache(Vector &values, idx_t count) override {
		D_ASSERT(CanCache());
		return CreateBooleanCache(*this, values, count);
	}

	idx_t FilterSelection(SelectionVector &sel, Vector &vector, idx_t scan_count,
	                      idx_t &approved_tuple_count) override {
		if (approved_tuple_count == 0) {
			return 0;
		}
		if (!filter || !filter->IsInitialized()) {
			return approved_tuple_count;
		}
		if (stats && !stats->IsActive()) {
			stats->Update(0, 0);
			return approved_tuple_count;
		}

		const auto hash_capacity = sel.IsSet() ? scan_count : approved_tuple_count;
		PrepareCapacity(hash_capacity);
		if (sel.IsSet() && sel.data() == bloom_sel.data()) {
			bloom_sel.Initialize(current_capacity);
		}
		if (sel.IsSet()) {
			VectorOperations::Hash(vector, hashes, sel, approved_tuple_count);
			if (hashes.GetVectorType() == VectorType::FLAT_VECTOR) {
				FlatVector::SetSize(hashes, count_t(hash_capacity));
			}
		} else {
			VectorOperations::Hash(vector, hashes, approved_tuple_count);
		}

		optional_ptr<const SelectionVector> active_sel = sel.IsSet() ? &sel : nullptr;
		const auto bloom_count = ProbeBloomFilter(active_sel, approved_tuple_count);
		if (filters_null_values || bloom_count == approved_tuple_count) {
			if (stats) {
				stats->Update(bloom_count, approved_tuple_count);
			}
			TranslateSelection(sel, bloom_count, approved_tuple_count);
			approved_tuple_count = bloom_count;
			return approved_tuple_count;
		}

		auto result_count = AddNullsToBloomSelection(sel, vector, bloom_count, approved_tuple_count);
		if (stats) {
			stats->Update(result_count, approved_tuple_count);
		}
		approved_tuple_count = result_count;
		return approved_tuple_count;
	}

private:
	idx_t ProbeBloomFilter(optional_ptr<const SelectionVector> sel, idx_t approved_tuple_count) {
		const auto view = filter->GetReadView();
		if (hashes.GetVectorType() == VectorType::CONSTANT_VECTOR) {
			const auto hash = *ConstantVector::GetData<hash_t>(hashes);
			return view.LookupOne(hash) ? approved_tuple_count : 0;
		}
		if (hashes.GetVectorType() != VectorType::FLAT_VECTOR) {
			hashes.Flatten();
		}
		D_ASSERT(hashes.GetVectorType() == VectorType::FLAT_VECTOR);
		if (sel) {
			return view.LookupHashes(hashes, *sel, bloom_sel, approved_tuple_count);
		}
		return view.LookupHashes(hashes, bloom_sel, approved_tuple_count);
	}

	idx_t AddNullsToBloomSelection(SelectionVector &sel, Vector &vector, idx_t bloom_count,
	                               idx_t approved_tuple_count) {
		UnifiedVectorFormat input_data;
		vector.ToUnifiedFormat(input_data);
		if (input_data.validity.CannotHaveNull()) {
			TranslateSelection(sel, bloom_count, approved_tuple_count);
			return bloom_count;
		}

		PrepareResultCapacity(approved_tuple_count);
		idx_t result_count = 0;
		idx_t bloom_idx = 0;
		for (idx_t i = 0; i < approved_tuple_count; i++) {
			const auto matched = bloom_idx < bloom_count && bloom_sel.get_index_unsafe(bloom_idx) == i;
			if (matched) {
				bloom_idx++;
			}
			const auto idx = sel.IsSet() ? sel.get_index(i) : i;
			const auto input_idx = input_data.sel->get_index(idx);
			bool passed;
			if (!input_data.validity.RowIsValid(input_idx)) {
				passed = !filters_null_values;
			} else {
				passed = matched;
			}
			if (passed) {
				result_sel.set_index(result_count++, idx);
			}
		}
		sel.Initialize(result_sel);
		return result_count;
	}

	void PrepareCapacity(idx_t count) {
		if (current_capacity >= count) {
			return;
		}
		hashes.Initialize(VectorDataInitialization::UNINITIALIZED, count);
		bloom_sel.Initialize(count);
		current_capacity = count;
	}

	void PrepareResultCapacity(idx_t count) {
		if (result_capacity >= count) {
			return;
		}
		result_sel.Initialize(count);
		result_capacity = count;
	}

	void TranslateSelection(SelectionVector &sel, idx_t result_count, idx_t approved_tuple_count) {
		if (result_count == approved_tuple_count) {
			return;
		}
		if (sel.IsSet()) {
			for (idx_t i = 0; i < result_count; i++) {
				const auto flat_sel_idx = bloom_sel.get_index(i);
				const auto original_sel_idx = sel.get_index(flat_sel_idx);
				sel.set_index(i, original_sel_idx);
			}
		} else {
			sel.Initialize(bloom_sel);
		}
	}

	std::shared_ptr<const BloomFilter> filter;
	bool filters_null_values;
	Vector hashes;
	SelectionVector bloom_sel;
	SelectionVector result_sel;
	idx_t current_capacity = 0;
	idx_t result_capacity = 0;
	std::unique_ptr<SelectivityOptionalFilterState::SelectivityStats> stats;
};

class PrefixRangeFilterExecutor final : public ExpressionFilterExecutor {
public:
	PrefixRangeFilterExecutor(const PrefixRangeFunctionData &data, bool inside_selectivity_optional)
	    : filter(data.filter), filters_null_values(data.filters_null_values) {
		if (!inside_selectivity_optional && data.n_vectors_to_check != 0) {
			stats = std::make_unique<SelectivityOptionalFilterState::SelectivityStats>(data.n_vectors_to_check,
			                                                                    data.selectivity_threshold);
		}
	}

	bool CanCache() const override {
		return !stats && filter && filter->IsInitialized() && filter->IsPublished();
	}
	std::unique_ptr<TableFilterCache> CreateCache(Vector &values, idx_t count) override {
		D_ASSERT(CanCache());
		return CreateBooleanCache(*this, values, count);
	}

	idx_t FilterSelection(SelectionVector &sel, Vector &vector, idx_t scan_count,
	                      idx_t &approved_tuple_count) override {
		if (approved_tuple_count == 0) {
			return 0;
		}
		if (!filter || !filter->IsInitialized()) {
			return approved_tuple_count;
		}
		if (stats && !stats->IsActive()) {
			stats->Update(0, 0);
			return approved_tuple_count;
		}

		PrepareCapacity(approved_tuple_count);
		if (sel.IsSet() && sel.data() == local_sel.data()) {
			local_sel.Initialize(current_capacity);
		}
		const auto has_selection = sel.IsSet();
		const auto result_count = has_selection ? filter->LookupKeys(vector, sel, local_sel, approved_tuple_count)
		                                        : filter->LookupKeys(vector, local_sel, approved_tuple_count);
		idx_t final_count;
		if (!filters_null_values && result_count != approved_tuple_count) {
			final_count = AddNullsToSelection(sel, vector, result_count, approved_tuple_count);
		} else {
			final_count = result_count;
			if (result_count != approved_tuple_count && has_selection) {
				TranslateSelection(sel, result_count);
			} else if (result_count != approved_tuple_count) {
				sel.Initialize(local_sel);
			}
		}
		if (stats) {
			stats->Update(final_count, approved_tuple_count);
		}
		approved_tuple_count = final_count;
		return approved_tuple_count;
	}

private:
	idx_t AddNullsToSelection(SelectionVector &sel, Vector &vector, idx_t filter_count, idx_t approved_tuple_count) {
		UnifiedVectorFormat input_data;
		vector.ToUnifiedFormat(input_data);
		if (input_data.validity.CannotHaveNull()) {
			if (sel.IsSet()) {
				TranslateSelection(sel, filter_count);
			} else if (filter_count != approved_tuple_count) {
				sel.Initialize(local_sel);
			}
			return filter_count;
		}

		idx_t result_count = 0;
		idx_t filter_idx = 0;
		for (idx_t i = 0; i < approved_tuple_count; i++) {
			const auto matched = filter_idx < filter_count && local_sel.get_index_unsafe(filter_idx) == i;
			filter_idx += matched;
			const auto idx = sel.IsSet() ? sel.get_index(i) : i;
			const auto input_idx = input_data.sel->get_index(idx);
			if (matched || !input_data.validity.RowIsValid(input_idx)) {
				result_sel.set_index(result_count++, idx);
			}
		}
		sel.Initialize(result_sel);
		return result_count;
	}

	void PrepareCapacity(idx_t count) {
		if (current_capacity >= count) {
			return;
		}
		local_sel.Initialize(count);
		result_sel.Initialize(count);
		current_capacity = count;
	}

	void TranslateSelection(SelectionVector &sel, idx_t result_count) {
		for (idx_t i = 0; i < result_count; i++) {
			result_sel.set_index(i, sel.get_index(local_sel.get_index(i)));
		}
		sel.Initialize(result_sel);
	}

	optional_ptr<PrefixRangeFilter> filter;
	bool filters_null_values;
	SelectionVector local_sel;
	SelectionVector result_sel;
	idx_t current_capacity = 0;
	std::unique_ptr<SelectivityOptionalFilterState::SelectivityStats> stats;
};

static bool IsColumnReferenceFunction(const BoundFunctionExpression &func) {
	auto &children = func.GetChildren();
	if (children.size() != 1 || children[0]->GetExpressionClass() != ExpressionClass::BOUND_REF) {
		return false;
	}
	auto &ref = children[0]->Cast<BoundReferenceExpression>();
	return ref.Index() == 0;
}

static bool IsColumnReferenceExpression(const Expression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_REF) {
		return false;
	}
	auto &ref = expr.Cast<BoundReferenceExpression>();
	return ref.Index() == 0;
}

static bool IsSupportedComparisonType(PhysicalType type) {
	switch (type) {
	case PhysicalType::BOOL:
	case PhysicalType::INT8:
	case PhysicalType::INT16:
	case PhysicalType::INT32:
	case PhysicalType::INT64:
	case PhysicalType::INT128:
	case PhysicalType::UINT8:
	case PhysicalType::UINT16:
	case PhysicalType::UINT32:
	case PhysicalType::UINT64:
	case PhysicalType::UINT128:
	case PhysicalType::FLOAT:
	case PhysicalType::DOUBLE:
	case PhysicalType::INTERVAL:
	case PhysicalType::VARCHAR:
		return true;
	default:
		return false;
	}
}

static std::unique_ptr<ExpressionFilterExecutor> TryCreateComparisonExecutor(const BoundFunctionExpression &func) {
	auto comparison_type = func.GetExpressionType();
	switch (comparison_type) {
	case ExpressionType::COMPARE_EQUAL:
	case ExpressionType::COMPARE_NOTEQUAL:
	case ExpressionType::COMPARE_GREATERTHAN:
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
	case ExpressionType::COMPARE_LESSTHAN:
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		break;
	default:
		return nullptr;
	}

	auto &left = BoundComparisonExpression::Left(func);
	auto &right = BoundComparisonExpression::Right(func);
	optional_ptr<const BoundConstantExpression> constant;
	optional_ptr<const Expression> column;
	if (IsColumnReferenceExpression(left) && right.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		column = &left;
		constant = &right.Cast<BoundConstantExpression>();
	} else if (IsColumnReferenceExpression(right) && left.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		column = &right;
		comparison_type = FlipComparisonExpression(comparison_type);
		constant = &left.Cast<BoundConstantExpression>();
	}
	if (!constant) {
		return nullptr;
	}
	const auto column_type = column->GetReturnType().InternalType();
	const auto constant_type = constant->GetValue().type().InternalType();
	if (column_type != constant_type || !IsSupportedComparisonType(column_type)) {
		return nullptr;
	}
	return std::make_unique<ComparisonFilterExecutor>(comparison_type, constant->GetValue());
}

static std::unique_ptr<ExpressionFilterExecutor> TryCreateBetweenExecutor(const BoundFunctionExpression &func) {
	if (!BoundBetweenExpression::HasValidBindData(func) ||
	    !IsColumnReferenceExpression(BoundBetweenExpression::Input(func))) {
		return nullptr;
	}
	const auto column_type = BoundBetweenExpression::Input(func).GetReturnType().InternalType();
	if (!IsSupportedComparisonType(column_type)) {
		return nullptr;
	}
	std::vector<std::unique_ptr<ExpressionFilterExecutor>> children;
	const auto add = [&](const Expression &bound, ExpressionType comparison_type) {
		if (bound.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
			return false;
		}
		const auto &constant = bound.Cast<BoundConstantExpression>().GetValue();
		if (constant.type().InternalType() != column_type) {
			return false;
		}
		children.push_back(std::make_unique<ComparisonFilterExecutor>(comparison_type, constant));
		return true;
	};
	if (!add(BoundBetweenExpression::LowerBound(func), BoundBetweenExpression::LowerComparisonType(func)) ||
	    !add(BoundBetweenExpression::UpperBound(func), BoundBetweenExpression::UpperComparisonType(func))) {
		return nullptr;
	}
	return std::make_unique<ConjunctionAndFilterExecutor>(std::move(children));
}

static std::unique_ptr<ExpressionFilterExecutor> TryCreateInExecutor(const BoundOperatorExpression &expr) {
	auto &expressions = expr.GetChildren();
	if (expressions.size() < 2 || !IsColumnReferenceExpression(*expressions[0])) {
		return nullptr;
	}
	const auto type = expressions[0]->GetReturnType().InternalType();
	if (!IsSupportedComparisonType(type)) {
		return nullptr;
	}
	std::vector<Value> literals;
	for (idx_t i = 1; i < expressions.size(); i++) {
		if (expressions[i]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
			return nullptr;
		}
		const auto &constant = expressions[i]->Cast<BoundConstantExpression>().GetValue();
		if (constant.type().InternalType() != type) {
			return nullptr;
		}
		if (!constant.IsNull()) {
			literals.push_back(constant);
		}
	}
	return VisitPhysicalType<true>(type, [&]<class T>() -> std::unique_ptr<ExpressionFilterExecutor> {
		return std::make_unique<InFilterExecutor<T>>(std::move(literals));
	});
}

static std::unique_ptr<ExpressionFilterExecutor> TryCreateFunctionExecutor(const BoundFunctionExpression &func,
                                                                      bool inside_selectivity_optional,
                                                                      FilterReorder reorder) {
	if (func.GetExpressionType() == ExpressionType::COMPARE_BETWEEN) {
		return TryCreateBetweenExecutor(func);
	}
	if (func.GetChildren().size() == 2 && BoundComparisonExpression::IsComparison(func.GetExpressionType())) {
		return TryCreateComparisonExecutor(func);
	}
	if (!IsColumnReferenceFunction(func)) {
		return nullptr;
	}

	const auto &func_name = func.Function().GetName();
	if (func_name == OptionalFilterScalarFun::NAME) {
		return std::make_unique<OptionalFilterExecutor>();
	}
	if (func_name == DynamicFilterScalarFun::NAME) {
		if (!func.BindInfo()) {
			return nullptr;
		}
		auto &filter_data = func.BindInfo()->Cast<DynamicFilterFunctionData>().filter_data;
		const auto &column_type = func.GetChildren()[0]->GetReturnType();
		if (!filter_data || !IsSupportedComparisonType(column_type.InternalType())) {
			return nullptr;
		}
		return std::make_unique<DynamicFilterExecutor>(filter_data, column_type);
	}
	if (func_name == SelectivityOptionalFilterScalarFun::NAME) {
		auto optional_child = ExpressionFilter::GetOptionalFilterChild(func);
		if (!optional_child) {
			return std::make_unique<OptionalFilterExecutor>();
		}
		auto child = TryCreateFastExecutor(*optional_child, true, reorder);
		if (!child) {
			return nullptr;
		}
		auto &data = func.BindInfo()->Cast<SelectivityOptionalFilterFunctionData>();
		return std::make_unique<SelectivityOptionalFilterExecutor>(std::move(child), data.n_vectors_to_check,
		                                                    data.selectivity_threshold);
	}
	if (func_name == BloomFilterScalarFun::NAME) {
		if (!func.BindInfo()) {
			return nullptr;
		}
		return std::make_unique<BloomFilterExecutor>(func.BindInfo()->Cast<BloomFilterFunctionData>(),
		                                      inside_selectivity_optional);
	}
	if (func_name == PrefixRangeScalarFun::NAME) {
		if (!func.BindInfo()) {
			return nullptr;
		}
		return std::make_unique<PrefixRangeFilterExecutor>(func.BindInfo()->Cast<PrefixRangeFunctionData>(),
		                                            inside_selectivity_optional);
	}
	return nullptr;
}

static std::unique_ptr<ExpressionFilterExecutor> TryCreateFastExecutor(const Expression &expression,
                                                                  bool inside_selectivity_optional,
                                                                  FilterReorder reorder) {
	switch (expression.GetExpressionClass()) {
	case ExpressionClass::BOUND_FUNCTION:
		return TryCreateFunctionExecutor(expression.Cast<BoundFunctionExpression>(), inside_selectivity_optional,
		                                 reorder);
	case ExpressionClass::BOUND_OPERATOR: {
		auto &op = expression.Cast<BoundOperatorExpression>();
		if (op.GetExpressionType() == ExpressionType::COMPARE_IN) {
			return TryCreateInExecutor(op);
		}
		if (op.GetChildren().size() != 1 || !IsColumnReferenceExpression(*op.GetChildren()[0])) {
			return nullptr;
		}
		switch (op.GetExpressionType()) {
		case ExpressionType::OPERATOR_IS_NULL:
			return std::make_unique<NullFilterExecutor<true>>();
		case ExpressionType::OPERATOR_IS_NOT_NULL:
			return std::make_unique<NullFilterExecutor<false>>();
		default:
			return nullptr;
		}
	}
	case ExpressionClass::BOUND_CONJUNCTION: {
		if (expression.GetExpressionType() != ExpressionType::CONJUNCTION_AND &&
		    expression.GetExpressionType() != ExpressionType::CONJUNCTION_OR) {
			return nullptr;
		}
		auto &conjunction = expression.Cast<BoundConjunctionExpression>();
		struct FilterCost {
			std::unique_ptr<ExpressionFilterExecutor> executor;
			idx_t cost;
		};
		std::vector<FilterCost> filters;
		const auto is_and = expression.GetExpressionType() == ExpressionType::CONJUNCTION_AND;
		for (auto &child_expr : conjunction.GetChildren()) {
			auto child_executor = TryCreateFastExecutor(*child_expr, inside_selectivity_optional, reorder);
			if (!child_executor) {
				return nullptr;
			}
			filters.push_back({std::move(child_executor), is_and ? ExpressionHeuristics::Cost(*child_expr) : 0});
		}
		if (is_and) {
			std::stable_sort(filters.begin(), filters.end(),
			                 [](const FilterCost &left, const FilterCost &right) { return left.cost < right.cost; });
		}
		std::vector<std::unique_ptr<ExpressionFilterExecutor>> children;
		for (auto &filter : filters) {
			children.push_back(std::move(filter.executor));
		}
		if (is_and) {
			return std::make_unique<ConjunctionAndFilterExecutor>(expression, reorder, std::move(children));
		}
		return std::make_unique<ConjunctionOrFilterExecutor>(std::move(children));
	}
	default:
		return nullptr;
	}
}

std::unique_ptr<ExpressionFilterExecutor> ExpressionFilterExecutor::TryCreate(const Expression &expression,
                                                                          FilterReorder reorder) {
	return TryCreateFastExecutor(expression, false, reorder);
}

std::unique_ptr<TableFilterState> TableFilterState::Initialize(ClientContext &context, const TableFilter &filter) {
	auto &expr_filter = ExpressionFilter::GetExpressionFilter(filter, "TableFilterState::Initialize");
	return std::make_unique<ExpressionFilterState>(context, *expr_filter.expr);
}

} // namespace duckdb
