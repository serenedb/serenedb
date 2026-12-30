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

#include <algorithm>
#include <cstdlib>
#include <utility>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/function/binder.hpp"
#include "server/function/scalar/list/functions.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/string/string_common.hpp"
#include "server/parser/expression/operator.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

struct ListSliceBindData : public FunctionData {
  ListSliceBindData(const LogicalType& return_type_p, bool begin_is_empty_p,
                    bool end_is_empty_p, bool from_zero_p)
    : return_type(return_type_p),
      begin_is_empty(begin_is_empty_p),
      end_is_empty(end_is_empty_p),
      from_zero(from_zero_p) {}
  LogicalType return_type;
  bool begin_is_empty;
  bool end_is_empty;
  bool from_zero;

 public:
  bool Equals(const FunctionData& other_p) const override;
  std::unique_ptr<FunctionData> Copy() const override;
};

bool ListSliceBindData::Equals(const FunctionData& other_p) const {
  auto& other = downCast<ListSliceBindData>(other_p);
  return return_type == other.return_type &&
         begin_is_empty == other.begin_is_empty &&
         end_is_empty == other.end_is_empty && from_zero == other.from_zero;
}

std::unique_ptr<FunctionData> ListSliceBindData::Copy() const {
  return std::make_unique<ListSliceBindData>(return_type, begin_is_empty,
                                             end_is_empty, from_zero);
}

namespace {

struct BlobSliceOperations {
  using Type = string_t;

  static int64_t ValueLength(const string_t& value) {
    return UnsafeNumericCast<int64_t>(value.GetSize());
  }

  static string_t SliceValue(Vector& result, const string_t& input,
                             int64_t begin, int64_t end) {
    return SubstringASCII(result, input, begin + 1, end - begin);
  }
};

struct StringSliceOperations {
  using Type = string_t;

  static int64_t ValueLength(const string_t& value) {
    return Length<string_t, int64_t>(value);
  }

  static string_t SliceValue(Vector& result, const string_t& input,
                             int64_t begin, int64_t end) {
    return SubstringUnicode(result, input, begin + 1, end - begin);
  }
};

template<bool FROM_ZERO>
struct ListSliceOperations {
  using Type = list_entry_t;
  static constexpr bool kFromZero = FROM_ZERO;

  static int64_t ValueLength(const list_entry_t& value) {
    return UnsafeNumericCast<int64_t>(value.length);
  }

  static list_entry_t SliceValue(Vector& result, const list_entry_t& input,
                                 int64_t begin, int64_t end) {
    return {input.offset + UnsafeNumericCast<idx_t>(begin),
            UnsafeNumericCast<idx_t>(end - begin)};
  }
};

//! Positions count from 1, and from -1 backwards; turns them into offsets
//! within the elements
void ClampSlice(int64_t& begin, int64_t& end, int64_t length) {
  begin -= begin != 0 && begin != std::numeric_limits<int64_t>::min();
  if (begin < -length) {
    begin = 0;
    if (end < -length) {
      end = 0;
      return;
    }
  }
  const auto clamp = [&](int64_t index) {
    return index < 0 ? index + 1 + length : std::min(index, length);
  };
  begin = clamp(begin);
  end = std::max(begin, clamp(end));
}

[[noreturn]] IRS_NO_INLINE void ThrowZeroStep() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("Slice step cannot be zero"));
}

list_entry_t SliceWithSteps(const list_entry_t& input, int64_t begin,
                            int64_t end, int64_t step, SelectionVector& sel,
                            idx_t& sel_idx) {
  if (begin == end) {
    return {sel_idx, 0};
  }
  if (step == 0) {
    ThrowZeroStep();
  }
  const auto stride = static_cast<idx_t>(std::abs(step));
  const list_entry_t result{
    sel_idx, (static_cast<idx_t>(end - begin) + stride - 1) / stride};
  auto child_idx =
    input.offset + static_cast<idx_t>(step < 0 ? end - 1 : begin);
  for (idx_t i = 0; i < result.length; i++) {
    sel.set_index(sel_idx++, child_idx);
    child_idx += static_cast<idx_t>(step);
  }
  return result;
}

template<typename OP>
void ExecuteSlice(DataChunk& args, const ListSliceBindData& info,
                  Vector& result) {
  using T = OP::Type;
  const auto count = args.size();
  const auto indexes = [&](idx_t column, bool is_empty) {
    return column < args.ColumnCount() && !is_empty
             ? std::optional(args.data[column].Values<int64_t>())
             : std::nullopt;
  };
  const auto inputs = args.data[0].Values<T>();
  const auto begins = indexes(1, info.begin_is_empty);
  const auto ends = indexes(2, info.end_is_empty);
  const auto steps = indexes(3, false);

  SelectionVector sel;
  idx_t sel_idx = 0;
  if (steps) {
    sel.Initialize(ListVector::GetTotalEntryCount(args.data[0]));
  }

  auto result_data = FlatVector::Writer<T>(result, count);
  for (idx_t i = 0; i < count; ++i) {
    const auto input = inputs[i];
    if (!input.IsValid() || (begins && !(*begins)[i].IsValid()) ||
        (ends && !(*ends)[i].IsValid()) || (steps && !(*steps)[i].IsValid())) {
      result_data.WriteNull();
      continue;
    }

    const auto& value = input.GetValue();
    const auto length = OP::ValueLength(value);
    auto begin = begins ? (*begins)[i].GetValue() : 0;
    auto end = ends ? (*ends)[i].GetValue() : length;
    if constexpr (requires { requires OP::kFromZero; }) {
      if (begins) {
        begin = std::clamp<int64_t>(begin, 0, length) + 1;
      }
      if (ends) {
        end = std::clamp<int64_t>(end, -1, length) + 1;
      }
    }
    const auto step = steps ? (*steps)[i].GetValue() : 1;
    if (step < 0) {
      std::swap(begin, end);
      begin = ends ? begin : 0;
      end = begins ? end : length;
    }
    ClampSlice(begin, end, length);

    if constexpr (std::is_same_v<T, string_t>) {
      D_ASSERT(!steps);
      result_data.WriteStringRef(OP::SliceValue(result, value, begin, end));
    } else {
      result_data.WriteValue(
        steps ? SliceWithSteps(value, begin, end, step, sel, sel_idx)
              : OP::SliceValue(result, value, begin, end));
    }
  }
  if constexpr (std::is_same_v<T, string_t>) {
    StringVector::AddHeapReference(result, args.data[0]);
  } else if (steps) {
    auto& child = ListVector::GetChildMutable(result);
    child.Slice(sel, sel_idx);
    child.Flatten();
    ListVector::SetListSize(result, sel_idx);
  }
  result.Verify();
}

void ArraySliceFunction(DataChunk& args, ExpressionState& state,
                        Vector& result) {
  D_ASSERT(args.ColumnCount() == 3 || args.ColumnCount() == 4);

  if (result.GetType().id() == LogicalTypeId::SQLNULL) {
    ConstantVector::SetNull(result, count_t(args.size()));
    return;
  }

  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& info = downCast<ListSliceBindData>(*func_expr.BindInfo());
  switch (result.GetType().id()) {
    case LogicalTypeId::LIST:
      ListVector::GetChildMutable(result).Reference(
        ListVector::GetChild(args.data[0]));
      irs::Resolve(info.from_zero, [&]<bool FROM_ZERO> {
        ExecuteSlice<ListSliceOperations<FROM_ZERO>>(args, info, result);
      });
      break;
    case LogicalTypeId::BLOB:
      ExecuteSlice<BlobSliceOperations>(args, info, result);
      break;
    case LogicalTypeId::VARCHAR:
      ExecuteSlice<StringSliceOperations>(args, info, result);
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Specifier type not implemented"));
  }
}

//! An omitted slice bound is parsed as an empty list constructor (see
//! OperatorExpression::EmptySliceBound)
bool CheckIfParamIsEmpty(std::unique_ptr<duckdb::Expression>& param) {
  if (param->GetReturnType().id() != LogicalTypeId::LIST) {
    return false;
  }
  if (param->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
    auto& function = downCast<BoundFunctionExpression>(*param);
    if (function.Function().GetName() == "list_value" &&
        function.GetChildren().empty()) {
      return true;
    }
  }
  const auto* value = BoundConstantExpression::TryGetNotNull(*param);
  if (value && ListValue::GetChildren(*value).empty()) {
    return true;
  }
  // the user has entered a list instead of a BIGINT
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
    ERR_MSG("The upper and lower bounds of the slice must be a BIGINT"));
}

std::unique_ptr<FunctionData> ArraySliceBind(BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  D_ASSERT(arguments.size() == 3 || arguments.size() == 4);
  D_ASSERT(bound_function.GetArguments().size() == 3 ||
           bound_function.GetArguments().size() == 4);

  FunctionBinder::DropDomain(context, arguments[0]);
  const bool from_zero =
    irs::pg::IsCatalogVector(arguments[0]->GetReturnType());
  switch (arguments[0]->GetReturnType().id()) {
    case LogicalTypeId::ARRAY: {
      // Cast to list
      auto child_type = ArrayType::GetChildType(arguments[0]->GetReturnType());
      auto target_type = LogicalType::LIST(child_type);
      arguments[0] = BoundCastExpression::AddCastToType(
        context, std::move(arguments[0]), target_type);
      bound_function.SetReturnType(arguments[0]->GetReturnType());
    } break;
    case LogicalTypeId::LIST:
      // The result is the same type
      bound_function.SetReturnType(
        from_zero ? arguments[0]->GetReturnType().WithoutName()
                  : arguments[0]->GetReturnType());
      break;
    case LogicalTypeId::BLOB:
    case LogicalTypeId::VARCHAR:
      // string slice returns a string
      if (bound_function.GetArguments().size() == 4) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG(
            "Slice with steps has not been implemented for string types, you "
            "can consider rewriting your query as follows:\n SELECT "
            "array_to_string((str_split(string, '')[begin:end:step], '');"));
      }
      if (arguments[0]->GetReturnType().IsJSONType()) {
        // This is needed to avoid producing invalid JSON
        bound_function.GetArguments()[0] = LogicalType::VARCHAR;
        bound_function.SetReturnType(LogicalType::VARCHAR);
      } else {
        bound_function.SetReturnType(arguments[0]->GetReturnType());
      }
      for (idx_t i = 1; i < 3; i++) {
        if (arguments[i]->GetReturnType().id() != LogicalTypeId::LIST) {
          bound_function.GetArguments()[i] = LogicalType::BIGINT;
        }
      }
      break;
    case LogicalTypeId::SQLNULL:
    case LogicalTypeId::UNKNOWN:
      bound_function.GetArguments()[0] = LogicalTypeId::UNKNOWN;
      bound_function.SetReturnType(LogicalType::SQLNULL);
      break;
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
        ERR_MSG("ARRAY_SLICE can only operate on LISTs and VARCHARs"));
  }

  bool begin_is_empty = CheckIfParamIsEmpty(arguments[1]);
  if (!begin_is_empty) {
    bound_function.GetArguments()[1] = LogicalType::BIGINT;
  }
  bool end_is_empty = CheckIfParamIsEmpty(arguments[2]);
  if (!end_is_empty) {
    bound_function.GetArguments()[2] = LogicalType::BIGINT;
  }

  return std::make_unique<ListSliceBindData>(
    bound_function.GetReturnType(), begin_is_empty, end_is_empty, from_zero);
}

std::unique_ptr<BaseStatistics> ArraySlicePropagateStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  auto& expr = input.expr;
  auto& children = expr.GetChildren();
  if (expr.GetReturnType().id() != LogicalTypeId::VARCHAR ||
      children.size() != 3 || !input.bind_data) {
    return nullptr;
  }

  auto& bind_data = downCast<ListSliceBindData>(*input.bind_data);
  const auto begin = bind_data.begin_is_empty
                       ? 0
                       : BoundConstantExpression::TryGetInt64(*children[1]);
  if (!begin || *begin < 0) {
    return nullptr;
  }
  idx_t start_character_index = *begin > 0 ? NumericCast<idx_t>(*begin - 1) : 0;

  optional_idx character_count;
  if (!bind_data.end_is_empty) {
    const auto end = BoundConstantExpression::TryGetInt64(*children[2]);
    if (!end || *end < 0) {
      return nullptr;
    }
    auto end_character_count = NumericCast<idx_t>(*end);
    character_count = end_character_count > start_character_index
                        ? (end_character_count - start_character_index)
                        : 0;
  }
  return PropagateStringSliceStats(input, start_character_index,
                                   character_count);
}

std::unique_ptr<ParsedExpression> ArraySliceUnbind(FunctionUnbindInput& input) {
  if ((input.children.size() != 3 && input.children.size() != 4) ||
      !input.expression.BindInfo()) {
    return nullptr;
  }
  auto& data = downCast<ListSliceBindData>(*input.expression.BindInfo());
  for (idx_t i = 1; i < 3; i++) {
    auto& child = *input.expression.GetChildren()[i];
    if (child.GetReturnType().id() != LogicalTypeId::LIST) {
      continue;
    }
    if (const auto* value = BoundConstantExpression::TryGet(child)) {
      if (!value->IsNull() && ListValue::GetChildren(*value).empty()) {
        continue;
      }
    } else if (child.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
      auto& function = downCast<BoundFunctionExpression>(child);
      auto& definition = function.Function().GetDefinition();
      if (definition && definition->GetName() == "list_value" &&
          function.GetChildren().empty()) {
        continue;
      }
    }
    return nullptr;
  }
  if (data.begin_is_empty) {
    input.children[1] = OperatorExpression::EmptySliceBound();
  }
  if (data.end_is_empty) {
    input.children[2] = OperatorExpression::EmptySliceBound();
  }
  return std::make_unique<OperatorExpression>(ExpressionType::ARRAY_SLICE,
                                              std::move(input.children));
}

}  // namespace
ScalarFunctionSet ListSliceFun::GetFunctions() {
  // the arguments and return types are actually set in the binder function
  ScalarFunction fun({}, LogicalType::ANY, ArraySliceFunction, ArraySliceBind);
  fun.GetSignature()
    .AddParameter("list", LogicalType::ANY)
    .AddParameter("begin", LogicalType::ANY)
    .AddParameter("end", LogicalType::ANY);
  fun.SetStatisticsCallback(ArraySlicePropagateStats);
  fun.SetUnbindCallback(ArraySliceUnbind);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  fun.SetFallible();
  ScalarFunctionSet set;
  set.AddFunction(fun);
  fun.GetSignature().AddParameter("step", LogicalType::BIGINT);
  set.AddFunction(fun);
  return set;
}

}  // namespace duckdb
