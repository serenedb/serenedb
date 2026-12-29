////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <absl/base/internal/endian.h>

#include <algorithm>
#include <array>
#include <bit>
#include <type_traits>
#include <utility>

#include "iresearch/runtime/config.hpp"
#include "iresearch/types/null_value.hpp"
#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/function/aggregate/distributive/functions.hpp"
#include "server/function/aggregate/distributive_function_utils.hpp"
#include "server/function/aggregate/minmax_n_helpers.hpp"
#include "server/function/aggregate/operators.hpp"
#include "server/function/aggregate/sort_key_helpers.hpp"
#include "server/function/aggregate_state_layout.hpp"
#include "server/function/binder.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/parser/expression/function.hpp"
#include "server/planner/expression/aggregate.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {
namespace {

template<typename T>
struct MinMaxState {
  using value_type = T;
  //! The value is exported with the aggregate's return type (e.g. DATE or UUID
  //! instead of the physical type)
  using STATE_TYPE = OptionalStateType<StateTypedValue<T, StateReturnType>>;
  T value;
  bool is_set;
};

template<typename T, typename OP>
AggregateFunction GetPlainMinMax(const LogicalType& type) {
  AggregateFunction function =
    AggregateFunction::UnaryAggregate<MinMaxState<T>, T, T, OP>(type, type);
  function.SetPlainStateValue<MinMaxState<T>>();
  return function;
}

template<typename OP>
static AggregateFunction GetUnaryAggregate(const LogicalType& type) {
  if (type.id() == LogicalTypeId::TIME_TZ) {
    return GetPlainMinMax<dtime_tz_t, OP>(type);
  }
  switch (type.InternalType()) {
    case PhysicalType::BOOL:
      return GetPlainMinMax<int8_t, OP>(type);
    case PhysicalType::INT8:
      return GetPlainMinMax<int8_t, OP>(type);
    case PhysicalType::INT16:
      return GetPlainMinMax<int16_t, OP>(type);
    case PhysicalType::INT32:
      return GetPlainMinMax<int32_t, OP>(type);
    case PhysicalType::INT64:
      return GetPlainMinMax<int64_t, OP>(type);
    case PhysicalType::UINT8:
      return GetPlainMinMax<uint8_t, OP>(type);
    case PhysicalType::UINT16:
      return GetPlainMinMax<uint16_t, OP>(type);
    case PhysicalType::UINT32:
      return GetPlainMinMax<uint32_t, OP>(type);
    case PhysicalType::UINT64:
      return GetPlainMinMax<uint64_t, OP>(type);
    case PhysicalType::INT128:
      return GetPlainMinMax<hugeint_t, OP>(type);
    case PhysicalType::UINT128:
      return GetPlainMinMax<uhugeint_t, OP>(type);
    case PhysicalType::FLOAT:
      return GetPlainMinMax<float, OP>(type);
    case PhysicalType::DOUBLE:
      return GetPlainMinMax<double, OP>(type);
    case PhysicalType::INTERVAL:
      return GetPlainMinMax<interval_t, OP>(type);
    default:
      throw InternalException("Unimplemented type for min/max aggregate");
  }
}

struct MinMaxBase {
  static constexpr bool PLAIN_STATE = true;

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void ConstantOperation(STATE& state, const INPUT_TYPE& input,
                                AggregateUnaryInput& unary_input, idx_t count) {
    OP::template Operation<INPUT_TYPE, STATE, OP>(state, input, unary_input);
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Operation(STATE& state, const INPUT_TYPE& input,
                        AggregateUnaryInput& unary_input) {
    if (!state.is_set) {
      OP::template Assign<INPUT_TYPE, STATE>(state, input, unary_input.input);
      state.is_set = true;
    } else {
      OP::template Execute<INPUT_TYPE, STATE>(state, input, unary_input.input);
    }
  }

  static bool IgnoreNull() { return true; }
};

template<typename REDUCE_OP>
struct NumericMinMaxBase : public MinMaxBase, public ClusteredStateCopy {
  template<typename INPUT_TYPE, typename STATE>
  static void Assign(STATE& state, INPUT_TYPE input, AggregateInputData&) {
    state.value = input;
  }

  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocal(STATE& local, const INPUT_TYPE& input) {
    if (!local.is_set) {
      local.value = input;
      local.is_set = true;
    } else {
      local.value =
        REDUCE_OP::template Operation<INPUT_TYPE>(local.value, input);
    }
  }

  template<typename INPUT_TYPE, typename STATE>
  static void UpdateClusteredLocal(STATE& local, const INPUT_TYPE& input,
                                   idx_t count) {
    if (count != 0) {
      UpdateClusteredLocal(local, input);
    }
  }
  template<typename INPUT_TYPE, typename STATE>
  static void Execute(STATE& state, INPUT_TYPE input, AggregateInputData&) {
    state.value = REDUCE_OP::template Operation<INPUT_TYPE>(state.value, input);
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (!state.is_set) {
      finalize_data.ReturnNull();
    } else {
      target = state.value;
    }
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target, AggregateInputData&) {
    if (!source.is_set) {
      return;
    }
    if (!target.is_set) {
      target = source;
    } else {
      using value_type = decltype(target.value);
      target.value =
        REDUCE_OP::template Operation<value_type>(target.value, source.value);
    }
  }
};

using MinOperation = NumericMinMaxBase<Min>;
using MaxOperation = NumericMinMaxBase<Max>;

//! Shared state layout for both MinMaxStringState and MinMaxSortKeyState.
//! Stores a string_t value (regular string or sort key blob) with power-of-two
//! allocation reuse.
struct BaseMinMaxStringState {
  string_t value;
  bool is_set;
  //! Must be wide enough for std::bit_ceil(MAX_STRING_SIZE), which does not fit
  //! in a uint32_t
  idx_t alloc_size;

  void Assign(string_t input, AggregateInputData& input_data) {
    if (input.IsInlined() || input_data.borrow_strings) {
      value = input;
      alloc_size = 0;
    } else {
      auto len = input.GetSize();
      char* ptr;
      if (alloc_size >= len) {
        ptr = value.GetDataWriteable();
      } else {
        alloc_size = std::bit_ceil(len);
        ptr = char_ptr_cast(input_data.allocator.Allocate(alloc_size));
      }
      memcpy(ptr, input.GetData(), len);
      value = string_t(ptr, UnsafeNumericCast<uint32_t>(len));
    }
  }
};

struct MinMaxStringState : BaseMinMaxStringState {
  //! The value is exported with the aggregate's return type - it can be e.g. a
  //! VARCHAR, BLOB or BIT value
  using STATE_TYPE = OptionalStateType<StateString<StateReturnType>>;
};

struct StringMinMaxBase : public MinMaxBase {
  template<typename INPUT_TYPE, typename STATE>
  static void Assign(STATE& state, INPUT_TYPE input,
                     AggregateInputData& input_data) {
    state.Assign(input, input_data);
  }

  template<typename T, typename STATE>
  static void Finalize(STATE& state, T& target,
                       AggregateFinalizeData& finalize_data) {
    if (!state.is_set) {
      finalize_data.ReturnNull();
    } else {
      target = StringVector::CopyBlob(finalize_data.result, state.value);
    }
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& input_data) {
    if (!source.is_set) {
      // source is NULL, nothing to do
      return;
    }
    if (!target.is_set) {
      // target is NULL, use source value directly
      Assign(target, source.value, input_data);
      target.is_set = true;
    } else {
      OP::template Execute<string_t, STATE>(target, source.value, input_data);
    }
  }
};

constexpr idx_t kBlockTexts = 64;

template<typename Compare>
constexpr uint64_t kFlip = std::is_same_v<Compare, LessThan> ? ~uint64_t{0} : 0;

struct TextRank {
  uint64_t first;
  uint64_t rest;
};

IRS_FORCE_INLINE inline bool IsAbove(const TextRank& left,
                                     const TextRank& right) {
  return (left.first > right.first) |
         ((left.first == right.first) & (left.rest > right.rest));
}

template<typename Compare>
IRS_FORCE_INLINE TextRank RankOf(const string_t& text) {
  const auto* const bytes = text.GetDataBranchless();
  const auto size =
    std::min<uint64_t>(text.GetSize(), string_t::INLINE_LENGTH + 1);
  const uint64_t last = absl::big_endian::Load32(bytes + sizeof(uint64_t));
  return {
    absl::big_endian::Load64(bytes) ^ kFlip<Compare>,
    (last << 32 | size) ^ kFlip<Compare>,
  };
}

template<typename Compare>
IRS_FORCE_INLINE TextRank MostRankOf(const string_t& text) {
  const auto [head, tail] = std::bit_cast<std::array<uint64_t, 2>>(text);
  const auto last = std::byteswap(tail);
  const auto unknown =
    static_cast<uint32_t>(head) <= string_t::INLINE_LENGTH ? 0 : ~uint64_t{0};
  return {
    ((std::byteswap(head >> 32) | last >> 32) ^ kFlip<Compare>) | unknown >> 32,
    ((last << 32 | static_cast<uint32_t>(head)) ^ kFlip<Compare>) | unknown,
  };
}

using Prefixes = irs::simd::U32x8;
constexpr auto kPrefixes = irs::simd::kLanes<Prefixes>;

IRS_FORCE_INLINE inline Prefixes PrefixesOf(const string_t* texts) {
  const auto pair = [&](size_t i) IRS_FORCE_INLINE {
    return irs::simd::Load<Prefixes>(texts + 2 * i);
  };
  const auto bytes = std::bit_cast<irs::simd::U8x32>(
    irs::simd::Join(__builtin_shufflevector(pair(0), pair(1), 1, 5, 9, 13),
                    __builtin_shufflevector(pair(2), pair(3), 1, 5, 9, 13)));
  return std::bit_cast<Prefixes>(__builtin_shufflevector(
    bytes, bytes, 3, 2, 1, 0, 7, 6, 5, 4, 11, 10, 9, 8, 15, 14, 13, 12, 19, 18,
    17, 16, 23, 22, 21, 20, 27, 26, 25, 24, 31, 30, 29, 28));
}

IRS_FORCE_INLINE inline Prefixes PrefixesOf(const string_t* texts,
                                            const sel_t* rows) {
  return [&]<size_t... I>(std::index_sequence<I...>) IRS_FORCE_INLINE {
    return Prefixes{texts[rows[I]].GetPrefixIntegerComparable()...};
  }(std::make_index_sequence<kPrefixes>{});
}

template<typename Compare>
IRS_FORCE_INLINE uint64_t BetterTexts(const string_t* __restrict texts,
                                      const sel_t* __restrict rows, idx_t begin,
                                      idx_t count, const string_t& best) {
  constexpr int kFewTexts = 8;
  constexpr auto kFlipPrefix = static_cast<uint32_t>(kFlip<Compare>);
  const auto prefix_of = [&](idx_t row) IRS_FORCE_INLINE {
    return texts[rows ? rows[begin + row] : begin + row]
      .GetPrefixIntegerComparable();
  };
  const auto best_prefix = best.GetPrefixIntegerComparable() ^ kFlipPrefix;
  uint64_t better = 0;
  idx_t row = 0;
  for (; row + kPrefixes <= count; row += kPrefixes) {
    const auto prefixes = rows ? PrefixesOf(texts, rows + begin + row)
                               : PrefixesOf(texts + begin + row);
    better |=
      uint64_t{irs::simd::MoveMask((prefixes ^ kFlipPrefix) >= best_prefix)}
      << row;
  }
  for (; row != count; ++row) {
    better |= uint64_t{(prefix_of(row) ^ kFlipPrefix) >= best_prefix} << row;
  }
  if (std::popcount(better) <= kFewTexts || !best.IsInlined()) {
    return better;
  }
  std::array<string_t, kBlockTexts> room;
  const auto in_order = RowsInOrder(texts, rows, begin, count, room.data());
  const auto best_rank = RankOf<Compare>(best);
  better = 0;
  for (row = 0; row != count; ++row) {
    const bool is_better =
      IsAbove(MostRankOf<Compare>(in_order[row]), best_rank);
    better |= uint64_t{is_better} << row;
  }
  return better;
}

template<typename COMPARE>
struct StringMinMaxOperation : public StringMinMaxBase {
  template<typename INPUT_TYPE, typename STATE>
  static void Execute(STATE& state, INPUT_TYPE input,
                      AggregateInputData& input_data) {
    if (COMPARE::template Operation<INPUT_TYPE>(input, state.value)) {
      Assign(state, input, input_data);
    }
  }

  template<typename Input, typename State, typename Op>
  static void ClusteredOp(State& state, const Input* texts,
                          AggregateUnaryInput& input, const sel_t* rows,
                          const SelectionVector& sel,
                          const ValidityMask& validity, idx_t begin,
                          idx_t end) {
    constexpr idx_t kFewRows = 16;
    bool skips_rows = true;
    ForEachValidBlock<kBlockTexts>(
      rows, sel, validity, begin, end,
      [&](const sel_t* block, idx_t first, idx_t count) {
        const auto text = [&](idx_t row) IRS_FORCE_INLINE -> const Input& {
          return texts[block ? block[first + row] : first + row];
        };
        const auto update = [&](idx_t row) IRS_FORCE_INLINE {
          Op::template Operation<Input, State, Op>(state, text(row), input);
        };
        if (!skips_rows || !state.is_set || count < kFewRows) {
          for (idx_t row = 0; row != count; ++row) {
            update(row);
          }
          return;
        }
        auto left =
          BetterTexts<COMPARE>(texts, block, first, count, state.value);
        if (left == 0) {
          return;
        }
        auto best = RankOf<COMPARE>(state.value);
        std::array<TextRank, kBlockTexts> ranks;
        uint64_t better = 0;
        for (; left != 0; left &= left - 1) {
          const idx_t row = std::countr_zero(left);
          ranks[row] = RankOf<COMPARE>(text(row));
          ranks[row].rest += text(row).IsInlined() ? 0 : 1;
          better |= uint64_t{IsAbove(ranks[row], best)} << row;
        }
        if (better == 0) {
          return;
        }
        idx_t top = std::countr_zero(better);
        for (left = better & (better - 1); left != 0; left &= left - 1) {
          const idx_t row = std::countr_zero(left);
          top = IsAbove(ranks[row], ranks[top]) ? row : top;
        }
        update(top);
        best = RankOf<COMPARE>(state.value);
        idx_t compared = 1;
        for (left = better & ~(uint64_t{1} << top); left != 0;
             left &= left - 1) {
          const idx_t row = std::countr_zero(left);
          if (IsAbove(ranks[row], best)) {
            update(row);
            best = RankOf<COMPARE>(state.value);
            ++compared;
          }
        }
        skips_rows = compared < count / 2;
      });
  }

  template<typename Input, typename State>
  static bool DictionaryOp(State& state, const Vector& vector,
                           const UnifiedVectorFormat& format,
                           AggregateInputData&, const sel_t*, idx_t rows) {
    const auto entries = DictionaryVector::DictionarySize(vector);
    if (!state.is_set || !entries.IsValid() || entries.GetIndex() > rows / 2) {
      return false;
    }
    constexpr bool kFromEnd = std::is_same_v<COMPARE, GreaterThan>;
    const auto* const texts = UnifiedVectorFormat::GetData<Input>(format);
    const auto size = entries.GetIndex();
    for (idx_t done = 0; done != size;) {
      const auto count = std::min(size - done, kBlockTexts);
      const auto first = kFromEnd ? size - done - count : done;
      for (auto left =
             BetterTexts<COMPARE>(texts, nullptr, first, count, state.value);
           left != 0; left &= left - 1) {
        const auto entry = first + std::countr_zero(left);
        if (format.validity.RowIsValid(entry) &&
            COMPARE::template Operation<Input>(texts[entry], state.value)) {
          return false;
        }
      }
      done += count;
    }
    return true;
  }
};

using MinOperationString = StringMinMaxOperation<LessThan>;
using MaxOperationString = StringMinMaxOperation<GreaterThan>;

template<OrderType ORDER_TYPE_TEMPLATED>
struct VectorMinMaxBase {
  static constexpr OrderType ORDER_TYPE = ORDER_TYPE_TEMPLATED;

  static bool IgnoreNull() { return true; }

  template<typename INPUT_TYPE, typename STATE>
  static void Assign(STATE& state, INPUT_TYPE input,
                     AggregateInputData& input_data) {
    state.Assign(input, input_data);
  }

  template<typename INPUT_TYPE, typename STATE, typename OP>
  static void Execute(STATE& state, INPUT_TYPE input,
                      AggregateInputData& input_data) {
    if (!state.is_set) {
      Assign(state, input, input_data);
      state.is_set = true;
      return;
    }
    if (LessThan::Operation<INPUT_TYPE>(input, state.value)) {
      Assign(state, input, input_data);
    }
  }

  template<typename STATE, typename OP>
  static void Combine(const STATE& source, STATE& target,
                      AggregateInputData& input_data) {
    if (!source.is_set) {
      // source is NULL, nothing to do
      return;
    }
    OP::template Execute<string_t, STATE, OP>(target, source.value, input_data);
  }

  template<typename STATE>
  static void Finalize(STATE& state, AggregateFinalizeData& finalize_data) {
    if (!state.is_set) {
      finalize_data.ReturnNull();
    } else {
      CreateSortKeyHelpers::DecodeSortKey(
        state.value, finalize_data.result, finalize_data.result_idx,
        OrderModifiers(ORDER_TYPE, OrderByNullType::NULLS_LAST));
    }
  }

  static std::unique_ptr<FunctionData> Bind(BindAggregateFunctionInput& input) {
    auto& function = input.GetBoundFunction();
    auto& arguments = input.GetArguments();
    function.GetArguments()[0] = arguments[0]->GetReturnType();
    function.SetReturnType(arguments[0]->GetReturnType());
    return nullptr;
  }
};

struct MinOperationVector : VectorMinMaxBase<OrderType::ASCENDING> {};

struct MaxOperationVector : VectorMinMaxBase<OrderType::DESCENDING> {};

template<OrderType ORDER>
struct MinMaxSortKeyState : BaseMinMaxStringState {
  using STATE_TYPE = OptionalStateType<StateSortKey<StateReturnType, ORDER>>;
};

template<typename OP>
static AggregateFunction GetMinMaxFunction(const LogicalType& type) {
  using STATE = MinMaxSortKeyState<OP::ORDER_TYPE>;
  auto result = AggregateFunction(
    {type}, LogicalType::BLOB, AggregateFunction::StateSize<STATE>,
    AggregateFunction::StateInitialize<STATE, OP>,
    AggregateSortKeyHelpers::UnaryUpdate<STATE, OP, OP::ORDER_TYPE, false>,
    AggregateFunction::StateCombine<STATE, OP>,
    AggregateFunction::StateVoidFinalize<STATE, OP>,
    FunctionNullHandling::DEFAULT_NULL_HANDLING, nullptr, OP::Bind);
  AggregateFunction::WireStructStateType<STATE>(result);
  return result;
}

template<typename OP, typename OP_STRING, typename OP_VECTOR>
static AggregateFunction GetMinMaxOperator(const LogicalType& type) {
  auto internal_type = type.InternalType();
  switch (internal_type) {
    case PhysicalType::VARCHAR:
      return AggregateFunction::UnaryAggregate<MinMaxStringState, string_t,
                                               string_t, OP_STRING>(type, type);
    case PhysicalType::LIST:
    case PhysicalType::STRUCT:
    case PhysicalType::ARRAY:
      return GetMinMaxFunction<OP_VECTOR>(type);
    default:
      return GetUnaryAggregate<OP>(type);
  }
}

template<typename OP, typename OP_STRING, typename OP_VECTOR>
std::unique_ptr<FunctionData> BindMinMax(BindAggregateFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  FunctionBinder::DropDomain(context, arguments[0]);
  auto input_type = arguments[0]->GetReturnType();

  // The generic non-VARCHAR collation path is not ready yet (see internal
  // #8704). BIT and nested types use explicit binary-comparable keys so min/max
  // follows the same logical order as comparisons and ORDER BY.
  const auto varchar_collation =
    input_type.id() == LogicalTypeId::VARCHAR &&
    (!StringType::GetCollation(input_type).empty() ||
     !Settings::Get<DefaultCollationSetting>(context).empty());
  const auto collation = input_type.id() == LogicalTypeId::BIT ||
                         varchar_collation || input_type.IsNested();
  auto collated_arg = collation ? arguments[0]->Copy() : nullptr;
  if (collation && ExpressionBinder::PushCollation(
                     context, collated_arg, collated_arg->GetReturnType())) {
    // If aggr function is min/max and uses collations, replace bound_function
    // with arg_min/arg_max to make sure the result's correctness.
    std::vector<LogicalType> types{arguments[0]->GetReturnType(),
                                   collated_arg->GetReturnType()};
    function.ReplaceImplementation(*GetBuiltinAggregateFunction(
      context, absl::StrCat("arg_", function.GetName()), types));
    function.SetSingleValueIdentity(true);

    // Bind function like arg_min/arg_max.
    arguments.push_back(std::move(collated_arg));
    function.GetArguments()[0] = arguments[0]->GetReturnType();
    function.GetArguments()[1] = arguments[1]->GetReturnType();
    function.SetReturnType(arguments[0]->GetReturnType());
    return std::make_unique<ArgMinMaxFunctionData>();
  }

  if (input_type.id() == LogicalTypeId::UNKNOWN) {
    throw ParameterNotResolvedException();
  }
  auto name = function.GetName();

  auto state_export_type = function.GetStateTypeCallback();
  auto minmax_func = GetMinMaxOperator<OP, OP_STRING, OP_VECTOR>(input_type);

  if (state_export_type) {
    minmax_func.SetStructStateExport(state_export_type);
  }
  minmax_func.SetName(std::move(name));
  minmax_func.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
  minmax_func.SetDistinctDependent(
    AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT);
  minmax_func.SetSingleValueIdentity(true);
  minmax_func.SetStatisticsCallback(
    AggregateFunction::PropagateInputValueStats);

  auto expr = minmax_func.Bind(context, std::move(arguments));
  arguments = std::move(expr->GetChildrenMutable());

  function.ReplaceImplementation(expr->Function());
  return std::move(expr->BindInfoMutable());
}

//! BindMinMax replaces a collated min/max with arg_min/arg_max over the
//! collation key, so the bound call has one more argument than the definition
//! and must be rendered under the replacement's own name
static std::unique_ptr<FunctionExpression> MinMaxUnbind(
  AggregateFunctionUnbindInput& input) {
  auto& function = input.expression.Function();
  const auto arguments = function.GetLogicalArguments().size();
  const bool replaced = input.children.size() == arguments + 1;
  if (!replaced && input.children.size() != arguments) {
    return nullptr;
  }
  return FunctionExpression::Builtin(
    replaced ? function.GetName() : function.GetDefinition()->name,
    std::move(input.children), sdb::catalog::Kind::Aggregate);
}

template<typename OP, typename OP_STRING, typename OP_VECTOR>
AggregateFunction GetMinMaxOperator(const std::string& name) {
  AggregateFunction fun(Identifier(name), {}, LogicalType::ANY, nullptr,
                        nullptr, nullptr, nullptr, nullptr, nullptr,
                        BindMinMax<OP, OP_STRING, OP_VECTOR>);
  fun.GetSignature().AddParameter("arg", LogicalTypeId::ANY);
  fun.SetUnbindCallback(MinMaxUnbind);
  return fun;
}

}  // namespace

AggregateFunction MinFunction::GetFunction() {
  return GetMinMaxOperator<MinOperation, MinOperationString,
                           MinOperationVector>("min");
}

AggregateFunction MaxFunction::GetFunction() {
  return GetMinMaxOperator<MaxOperation, MaxOperationString,
                           MaxOperationVector>("max");
}

//---------------------------------------------------
// MinMaxN
//---------------------------------------------------
namespace {

template<typename A, typename COMPARATOR>
struct MinMaxNState {
  using VAL_TYPE = A;

  BestNValues<typename VAL_TYPE::TYPE, NoValue, COMPARATOR> best;
};

template<typename STATE>
struct MinMaxNRows {
  MinMaxNRows(Vector inputs[], AggregateInputData& aggr_input)
    : allocator(aggr_input.allocator) {
    STATE::VAL_TYPE::PrepareData(inputs[0], extra_state, values, true);
    inputs[1].ToUnifiedFormat(counts);
  }

  void Insert(STATE& state, const idx_t row) {
    const auto idx = values.sel->get_index(row);
    if (!values.validity.RowIsValid(idx)) {
      return;
    }
    if (!state.best.IsInitialized()) {
      MinMaxNOperation::InitializeState(state, counts, row, "MIN/MAX");
    }
    const auto value = STATE::VAL_TYPE::Create(values, idx);
    if (!state.best.Rejects(value)) {
      state.best.Insert(allocator, value);
    }
  }

  ArenaAllocator& allocator;
  typename STATE::VAL_TYPE::EXTRA_STATE extra_state =
    STATE::VAL_TYPE::CreateExtraState();
  UnifiedVectorFormat values;
  UnifiedVectorFormat counts;
};

template<typename VAL_TYPE, typename COMPARATOR>
void SpecializeMinMaxNFunction(BoundAggregateFunction& function) {
  using STATE = MinMaxNState<VAL_TYPE, COMPARATOR>;
  MinMaxNOperation::SetCallbacks<STATE, MinMaxNRows<STATE>>(function);
}

template<typename COMPARATOR>
void SpecializeMinMaxNFunction(PhysicalType arg_type,
                               BoundAggregateFunction& function) {
  switch (arg_type) {
    case PhysicalType::VARCHAR:
      SpecializeMinMaxNFunction<MinMaxStringValue, COMPARATOR>(function);
      break;
    case PhysicalType::BOOL:
      SpecializeMinMaxNFunction<MinMaxFixedValue<bool>, COMPARATOR>(function);
      break;
    case PhysicalType::INT8:
      SpecializeMinMaxNFunction<MinMaxFixedValue<int8_t>, COMPARATOR>(function);
      break;
    case PhysicalType::INT16:
      SpecializeMinMaxNFunction<MinMaxFixedValue<int16_t>, COMPARATOR>(
        function);
      break;
    case PhysicalType::INT32:
      SpecializeMinMaxNFunction<MinMaxFixedValue<int32_t>, COMPARATOR>(
        function);
      break;
    case PhysicalType::INT64:
      SpecializeMinMaxNFunction<MinMaxFixedValue<int64_t>, COMPARATOR>(
        function);
      break;
    case PhysicalType::INT128:
      SpecializeMinMaxNFunction<MinMaxFixedValue<hugeint_t>, COMPARATOR>(
        function);
      break;
    case PhysicalType::UINT8:
      SpecializeMinMaxNFunction<MinMaxFixedValue<uint8_t>, COMPARATOR>(
        function);
      break;
    case PhysicalType::UINT16:
      SpecializeMinMaxNFunction<MinMaxFixedValue<uint16_t>, COMPARATOR>(
        function);
      break;
    case PhysicalType::UINT32:
      SpecializeMinMaxNFunction<MinMaxFixedValue<uint32_t>, COMPARATOR>(
        function);
      break;
    case PhysicalType::UINT64:
      SpecializeMinMaxNFunction<MinMaxFixedValue<uint64_t>, COMPARATOR>(
        function);
      break;
    case PhysicalType::UINT128:
      SpecializeMinMaxNFunction<MinMaxFixedValue<uhugeint_t>, COMPARATOR>(
        function);
      break;
    case PhysicalType::FLOAT:
      SpecializeMinMaxNFunction<MinMaxFixedValue<float>, COMPARATOR>(function);
      break;
    case PhysicalType::DOUBLE:
      SpecializeMinMaxNFunction<MinMaxFixedValue<double>, COMPARATOR>(function);
      break;
    default:
      SpecializeMinMaxNFunction<MinMaxFallbackValue, COMPARATOR>(function);
      break;
  }
}

template<typename COMPARATOR>
std::unique_ptr<FunctionData> MinMaxNBind(BindAggregateFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  for (const auto& arg : arguments) {
    if (arg->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
      throw ParameterNotResolvedException();
    }
  }
  FunctionBinder::DropDomain(context, arguments[0]);
  const auto arg_type = arguments[0]->GetReturnType();
  std::unique_ptr<Expression> collation_probe =
    std::make_unique<BoundReferenceExpression>(arg_type, storage_t(0));
  if (ExpressionBinder::PushCollation(context, collation_probe, arg_type)) {
    std::vector<LogicalType> types{arguments[0]->GetReturnType(),
                                   arguments[0]->GetReturnType(),
                                   arguments[1]->GetReturnType()};
    auto collated_function = GetBuiltinAggregateFunction(
      context, absl::StrCat("arg_", function.GetName()), types);

    std::vector<std::unique_ptr<Expression>> collated_arguments;
    collated_arguments.reserve(3);
    collated_arguments.push_back(arguments[0]->Copy());
    collated_arguments.push_back(std::move(arguments[0]));
    collated_arguments.push_back(std::move(arguments[1]));
    FunctionBinder function_binder(context);
    auto expr = function_binder.BindAggregateFunction(
      std::move(collated_function), std::move(collated_arguments));
    arguments = std::move(expr->GetChildrenMutable());
    function.ReplaceImplementation(expr->Function());
    return std::move(expr->BindInfoMutable());
  }

  const auto val_type = arguments[0]->GetReturnType().InternalType();

  // Specialize the function based on the input types
  SpecializeMinMaxNFunction<COMPARATOR>(val_type, function);

  function.SetReturnType(LogicalType::LIST(arguments[0]->GetReturnType()));
  return nullptr;
}

template<typename COMPARATOR>
AggregateFunction GetMinMaxNFunction() {
  AggregateFunction fun({}, LogicalType::LIST(LogicalType::ANY), nullptr,
                        nullptr, nullptr, nullptr, nullptr,
                        FunctionNullHandling::DEFAULT_NULL_HANDLING, nullptr,
                        MinMaxNBind<COMPARATOR>, nullptr);
  fun.GetSignature()
    .AddParameter("arg", LogicalTypeId::ANY)
    .AddParameter("n", LogicalType::BIGINT);
  fun.SetUnbindCallback(MinMaxUnbind);
  return fun;
}

}  // namespace
//---------------------------------------------------
// Function Registration
//---------------------------------------------------s
AggregateFunctionSet MinFun::GetFunctions() {
  AggregateFunctionSet min("min");
  min.AddFunction(MinFunction::GetFunction());
  min.AddFunction(GetMinMaxNFunction<LessThan>());
  return min;
}

AggregateFunctionSet MaxFun::GetFunctions() {
  AggregateFunctionSet max("max");
  max.AddFunction(MaxFunction::GetFunction());
  max.AddFunction(GetMinMaxNFunction<GreaterThan>());
  return max;
}

}  // namespace duckdb
