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

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <bit>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/types/bit.hpp"
#include "iresearch/types/statistics/list.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/catalog/types/mapping.hpp"
#include "server/execution/expression/state.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/scalar/list/list_concat.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/types/range.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/parameter.hpp"
#include "server/planner/expression_binder.hpp"

namespace duckdb {
namespace {

struct ConcatFunctionData : public FunctionData {
  ConcatFunctionData(const LogicalType& return_type_p, bool is_operator_p,
                     std::vector<ListConcatRole> roles_p = {})
    : return_type(return_type_p),
      is_operator(is_operator_p),
      roles(std::move(roles_p)) {}

  LogicalType return_type;

  bool is_operator = false;
  std::vector<ListConcatRole> roles;

 public:
  bool Equals(const FunctionData& other_p) const override;
  std::unique_ptr<FunctionData> Copy() const override;
};

bool ConcatFunctionData::Equals(const FunctionData& other_p) const {
  auto& other = downCast<ConcatFunctionData>(other_p);
  return return_type == other.return_type && is_operator == other.is_operator &&
         roles == other.roles;
}

std::unique_ptr<FunctionData> ConcatFunctionData::Copy() const {
  return std::make_unique<ConcatFunctionData>(return_type, is_operator, roles);
}

void StringConcatFunction(DataChunk& args, Vector& result,
                          bool null_if_any_null) {
  // iterate over the vectors to count how large the final string will be
  idx_t constant_lengths = 0;
  bool constant_null = false;
  std::vector<idx_t> result_lengths(args.size(), 0);
  std::vector<bool> row_null(null_if_any_null ? args.size() : 0, false);
  for (idx_t col_idx = 0; col_idx < args.ColumnCount(); col_idx++) {
    const auto& input = args.data[col_idx];
    D_ASSERT(input.GetType().InternalType() == PhysicalType::VARCHAR);
    if (input.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      if (ConstantVector::IsNull(input)) {
        // constant null, skip
        constant_null = true;
        continue;
      }
      auto input_data = ConstantVector::GetData<string_t>(input);
      constant_lengths += input_data->GetSize();
    } else {
      // now get the lengths of each of the input elements
      for (auto entry : input.Values<string_t>()) {
        if (!entry.IsValid()) {
          if (null_if_any_null) {
            row_null[entry.GetIndex()] = true;
          }
          continue;
        }
        result_lengths[entry.GetIndex()] += entry.GetValue().GetSize();
      }
    }
  }
  if (null_if_any_null && constant_null) {
    ConstantVector::SetNull(result, count_t(args.size()));
    return;
  }

  // first we allocate the empty strings for each of the values
  auto result_data = FlatVector::ScatterWriter<string_t>(result);
  for (idx_t i = 0; i < args.size(); i++) {
    if (null_if_any_null && row_null[i]) {
      result_data.SetInvalid(i);
      continue;
    }
    // allocate an empty string of the required size
    idx_t str_length = constant_lengths + result_lengths[i];
    result_data[i].EmptyString(str_length);
    // we reuse the result_lengths vector to store the currently appended size
    result_lengths[i] = 0;
  }

  // now that the empty space for the strings has been allocated, perform the
  // concatenation
  for (idx_t col_idx = 0; col_idx < args.ColumnCount(); col_idx++) {
    const auto& input = args.data[col_idx];

    // loop over the vector and concat to all results
    if (input.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      // constant vector
      if (ConstantVector::IsNull(input)) {
        // constant null, skip
        continue;
      }
      // append the constant vector to each of the strings
      auto input_data = ConstantVector::GetData<string_t>(input);
      auto input_ptr = input_data->GetData();
      auto input_len = input_data->GetSize();
      for (idx_t i = 0; i < args.size(); i++) {
        if (null_if_any_null && row_null[i]) {
          continue;
        }
        memcpy(result_data[i].GetDataWriteable() + result_lengths[i], input_ptr,
               input_len);
        result_lengths[i] += input_len;
      }
    } else {
      for (auto entry : input.Values<string_t>()) {
        if (!entry.IsValid()) {
          continue;
        }
        auto i = entry.GetIndex();
        if (null_if_any_null && row_null[i]) {
          continue;
        }
        auto& input_str = entry.GetValue();
        auto input_ptr = input_str.GetData();
        auto input_len = input_str.GetSize();
        memcpy(result_data[i].GetDataWriteable() + result_lengths[i], input_ptr,
               input_len);
        result_lengths[i] += input_len;
      }
    }
  }
  for (idx_t i = 0; i < args.size(); i++) {
    if (null_if_any_null && row_null[i]) {
      continue;
    }
    result_data[i].Finalize();
  }
}

string_t ConcatInlined(const string_t& a, const string_t& b) {
  D_ASSERT(a.GetSize() + b.GetSize() <= string_t::INLINE_LENGTH);
  constexpr auto LENGTH_BITS = 8 * (sizeof(string_t) - string_t::INLINE_LENGTH);
  const auto appended = std::bit_cast<__uint128_t>(b) >>
                        LENGTH_BITS << (8 * a.GetSize()) << LENGTH_BITS;
  return std::bit_cast<string_t>(std::bit_cast<__uint128_t>(a) + b.GetSize() +
                                 appended);
}

void ConcatOperator(DataChunk& args, ExpressionState& state, Vector& result) {
  BinaryExecutor::Execute<string_t, string_t, string_t>(
    args.data[0], args.data[1], result,
    [&](const string_t& a, const string_t& b) {
      auto a_length = a.GetSize();
      auto b_length = b.GetSize();

      auto target_length = a_length + b_length;
      if (target_length <= string_t::INLINE_LENGTH) {
        return ConcatInlined(a, b);
      }
      auto a_data = a.GetData();
      auto b_data = b.GetData();
      auto target = StringVector::EmptyString(result, target_length);
      auto target_data = target.GetDataWriteable();

      memcpy(target_data, a_data, a_length);
      memcpy(target_data + a_length, b_data, b_length);
      target.Finalize();
      return target;
    });
}

bitstring_t ConcatBitsInlined(const bitstring_t& a, idx_t a_bits,
                              const bitstring_t& b, idx_t b_bits) {
  constexpr auto PADDING_AT =
    8 * (sizeof(bitstring_t) - bitstring_t::INLINE_LENGTH);
  constexpr auto BITS_AT = PADDING_AT + 8;
  const auto load = [](const bitstring_t& value, idx_t bits) {
    const auto bytes = std::bit_cast<__uint128_t>(value) >> BITS_AT;
    return absl::gbswap_64(static_cast<uint64_t>(bytes)) << (-bits % 8);
  };
  const auto bits = a_bits + b_bits;
  const auto padding = -bits % 8;
  const auto joined = load(a, a_bits) | load(b, b_bits) >> a_bits;
  const auto padded = joined >> padding | ~(~uint64_t{0} >> padding);
  return std::bit_cast<bitstring_t>(
    __uint128_t{absl::gbswap_64(padded)} << BITS_AT | padding << PADDING_AT |
    ((bits + padding) / 8 + 1));
}

void BitConcatOperator(DataChunk& args, Vector& result) {
  BinaryExecutor::Execute<bitstring_t, bitstring_t, bitstring_t>(
    args.data[0], args.data[1], result,
    [&](const bitstring_t& a, const bitstring_t& b) {
      const auto a_bits = Bit::BitLength(a);
      const auto b_bits = Bit::BitLength(b);
      if (a_bits + b_bits <= 64 && b_bits != 0) {
        return ConcatBitsInlined(a, a_bits, b, b_bits);
      }
      auto target = StringVector::EmptyString(
        result, Bit::ComputeBitstringLen(a_bits + b_bits));
      Bit::Concat(a, b, target);
      return target;
    });
}

std::unique_ptr<FunctionLocalState> InitConcatState(
  ExpressionState&, const BoundFunctionExpression&, FunctionData* bind_data) {
  const auto& info = downCast<ConcatFunctionData>(*bind_data);
  return info.return_type.id() == LogicalTypeId::LIST
           ? ListConcat::InitLocalState(info.roles.size())
           : nullptr;
}

void ConcatFunction(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& info = downCast<ConcatFunctionData>(*func_expr.BindInfo());
  if (info.return_type.id() == LogicalTypeId::SQLNULL) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
    return;
  }
  if (info.return_type.id() == LogicalTypeId::LIST) {
    return ListConcat::Execute(args, info.roles, info.is_operator,
                               *ExecuteFunctionState::GetFunctionState(state),
                               result);
  }
  if (info.return_type.id() == LogicalTypeId::BIT) {
    return BitConcatOperator(args, result);
  }
  if (info.is_operator) {
    if (args.ColumnCount() == 2) {
      return ConcatOperator(args, state, result);
    }
    return StringConcatFunction(args, result, true);
  }
  return StringConcatFunction(args, result, false);
}

void SetArgumentType(BoundScalarFunction& bound_function,
                     const LogicalType& type) {
  for (auto& arg : bound_function.GetArguments()) {
    arg = type;
  }
  bound_function.SetReturnType(type);
}

bool IsJoinedAsList(const BoundScalarFunction& function,
                    const LogicalType& type, bool is_operator) {
  if (type.id() != LogicalTypeId::LIST ||
      function.GetReturnType().id() == LogicalTypeId::LIST) {
    return type.id() == LogicalTypeId::LIST ||
           type.id() == LogicalTypeId::ARRAY;
  }
  return is_operator ? !irs::pg::IsMultirange(type)
                     : irs::pg::IsArrayDimension(type);
}

bool IsStringLiteral(Expression& expr) {
  return expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
         ExpressionBinder::GetExpressionReturnType(expr).id() ==
           LogicalTypeId::STRING_LITERAL;
}

idx_t ArrayDimensions(const LogicalType& type) {
  const bool is_array =
    type.id() == LogicalTypeId::ARRAY ||
    (type.id() == LogicalTypeId::LIST && !irs::pg::IsMultirange(type));
  return is_array ? 1 + ArrayDimensions(ListOrArrayChildType(type)) : 0;
}

bool IsArrayRow(const LogicalType& type) {
  return type.id() != LogicalTypeId::MAP && irs::pg::IsArrayDimension(type);
}

void ReadQuotedArray(ClientContext& context,
                     std::unique_ptr<Expression>& quoted,
                     const LogicalType& array_type) {
  if (!ArrayDimensions(array_type)) {
    return;
  }
  if (BoundParameterExpression::IsUntyped(*quoted)) {
    quoted = BoundCastExpression::AddCastToType(
      context, std::move(quoted),
      ArrayType::ConvertDimensionsToList(array_type));
    return;
  }
  if (!IsStringLiteral(*quoted)) {
    return;
  }
  auto type = ListOrArrayChildType(array_type);
  while (IsArrayRow(type)) {
    type = ListOrArrayChildType(type);
  }
  bool has_braces = false;
  for (const char c : StringValue::Get(
         downCast<BoundConstantExpression>(*quoted).GetValue())) {
    if (c == '{') {
      type = LogicalType::LIST(type);
      has_braces = true;
    } else if (!absl::ascii_isspace(c)) {
      break;
    }
  }
  quoted = BoundCastExpression::AddCastToType(
    context, std::move(quoted),
    has_braces ? type : ArrayType::ConvertDimensionsToList(array_type));
}

bool IsArrayCat(const BoundScalarFunction& function) {
  return function.GetName() == "array_cat";
}

std::unique_ptr<FunctionData> BindListConcat(
  ClientContext& context, BoundScalarFunction& bound_function,
  std::span<std::unique_ptr<Expression>> arguments, bool is_operator) {
  if (is_operator && arguments.size() == 2) {
    ReadQuotedArray(context, arguments[0], arguments[1]->GetReturnType());
    ReadQuotedArray(context, arguments[1], arguments[0]->GetReturnType());
  }
  idx_t dimensions = 0;
  for (const auto& arg : arguments) {
    dimensions = std::max(dimensions, ArrayDimensions(arg->GetReturnType()));
  }
  std::vector<ListConcatRole> roles(arguments.size(), ListConcatRole::List);
  absl::c_transform(arguments, roles.begin(), [&](const auto& arg) {
    const auto& type = arg->GetReturnType();
    if (type.id() == LogicalTypeId::SQLNULL ||
        ArrayDimensions(type) + 1 != dimensions) {
      return ListConcatRole::List;
    }
    if (IsArrayRow(type)) {
      return ListConcatRole::Row;
    }
    return is_operator && !IsArrayCat(bound_function) ? ListConcatRole::Value
                                                      : ListConcatRole::List;
  });
  LogicalType child_type = LogicalType::SQLNULL;
  bool all_null = true;
  for (idx_t i = 0; i < arguments.size(); ++i) {
    auto& arg = arguments[i];
    auto& return_type = arg->GetReturnType();
    if (return_type == LogicalTypeId::SQLNULL) {
      // we mimic postgres behaviour: list_concat(NULL, my_list) = my_list
      continue;
    }
    all_null = false;
    if (return_type.id() == LogicalTypeId::UNKNOWN) {
      throw irs::ParameterNotResolved{};
    }
    const bool is_element = roles[i] != ListConcatRole::List;
    if (is_element ||
        IsJoinedAsList(bound_function, return_type, is_operator)) {
      const auto& next_type =
        is_element ? return_type : ListOrArrayChildType(return_type);
      if (LogicalType::TryGetMaxLogicalType(context, child_type, next_type,
                                            child_type)) {
        continue;
      }
      if (absl::c_all_of(
            roles, [](auto role) { return role == ListConcatRole::List; })) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
          ERR_MSG("Cannot concatenate lists of types ", child_type.ToString(),
                  "[] and ", next_type.ToString(),
                  "[] - an explicit cast is required"),
          CURSOR_POS(*arg));
      }
    }
    std::string type_list;
    for (idx_t arg_idx = 0; arg_idx < arguments.size(); arg_idx++) {
      absl::StrAppend(&type_list,
                      type_list.empty()                 ? ""
                      : arg_idx + 1 == arguments.size() ? " and "
                                                        : ", ",
                      arguments[arg_idx]->GetReturnType().ToString());
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG("Cannot concatenate types ", type_list,
                            " - an explicit cast is required"),
                    CURSOR_POS(*arg));
  }
  if (all_null) {
    // all arguments are NULL
    SetArgumentType(bound_function, LogicalTypeId::SQLNULL);
    return std::make_unique<ConcatFunctionData>(bound_function.GetReturnType(),
                                                is_operator);
  }
  SetArgumentType(bound_function, LogicalType::LIST(child_type));
  for (idx_t i = 0; i < arguments.size(); ++i) {
    if (roles[i] == ListConcatRole::Value && arguments[i]->IsFoldable()) {
      std::vector<std::unique_ptr<Expression>> elements;
      elements.push_back(std::move(arguments[i]));
      arguments[i] =
        BindBuiltinScalarFunction(context, "list_value", std::move(elements));
      roles[i] = ListConcatRole::List;
    } else if (roles[i] != ListConcatRole::List) {
      bound_function.GetArguments()[i] = child_type;
    }
  }
  return std::make_unique<ConcatFunctionData>(bound_function.GetReturnType(),
                                              is_operator, std::move(roles));
}

bool IsBitStringLiteral(const Expression& literal) {
  const auto* value = BoundConstantExpression::TryGet(literal);
  return value && value->DefaultTryCastAs(LogicalType::BIT);
}

std::unique_ptr<FunctionData> BindConcatFunctionInternal(
  ClientContext& context, BoundScalarFunction& bound_function,
  std::span<std::unique_ptr<Expression>> arguments, bool is_operator) {
  bool list_concat = false;
  bool all_null = true;
  // blob and bit string concat is only supported for the concat operator -
  // regular concat converts to varchar
  auto bytes_type = LogicalTypeId::VARCHAR;
  bool joins_text = !is_operator;
  bool has_text_literal = false;
  for (auto& arg : arguments) {
    if (arg->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
      all_null = false;
      continue;
    }
    if (IsStringLiteral(*arg)) {
      all_null = false;
      has_text_literal = has_text_literal || !IsBitStringLiteral(*arg);
      continue;
    }
    if (IsJoinedAsList(bound_function, arg->GetReturnType(), is_operator)) {
      list_concat = true;
    }
    const auto type = arg->GetReturnType().id();
    if (type == LogicalTypeId::SQLNULL) {
      continue;
    }
    all_null = false;
    if ((type == LogicalTypeId::BLOB || type == LogicalTypeId::BIT) &&
        (bytes_type == LogicalTypeId::VARCHAR || bytes_type == type)) {
      bytes_type = type;
    } else {
      joins_text = true;
    }
  }
  if (list_concat) {
    return BindListConcat(context, bound_function, arguments, is_operator);
  }
  if (is_operator) {
    bound_function.SetNullHandling(FunctionNullHandling::DEFAULT_NULL_HANDLING);
  }
  if (all_null) {
    if (is_operator) {
      SetArgumentType(bound_function, LogicalTypeId::SQLNULL);
      return std::make_unique<ConcatFunctionData>(
        bound_function.GetReturnType(), is_operator);
    }

    const auto& func_args = bound_function.GetArguments();
    if (!func_args.empty() && (func_args[0].id() == LogicalTypeId::LIST ||
                               func_args[0].id() == LogicalTypeId::ARRAY)) {
      SetArgumentType(bound_function, LogicalTypeId::SQLNULL);
      return std::make_unique<ConcatFunctionData>(
        bound_function.GetReturnType(), is_operator);
    }

    SetArgumentType(bound_function, LogicalTypeId::VARCHAR);
    return std::make_unique<ConcatFunctionData>(bound_function.GetReturnType(),
                                                is_operator);
  }
  if (joins_text || (bytes_type == LogicalTypeId::BIT && has_text_literal)) {
    bytes_type = LogicalTypeId::VARCHAR;
  }

  // we can now assume that the input is a string or castable to a string
  SetArgumentType(bound_function, bytes_type);
  return std::make_unique<ConcatFunctionData>(bound_function.GetReturnType(),
                                              is_operator);
}

std::unique_ptr<FunctionData> BindConcatFunction(
  BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  return BindConcatFunctionInternal(context, bound_function, arguments,
                                    IsArrayCat(bound_function));
}

std::unique_ptr<FunctionData> BindConcatOperator(
  BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  return BindConcatFunctionInternal(context, bound_function, arguments, true);
}

std::unique_ptr<BaseStatistics> ListConcatStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  const auto& roles = downCast<ConcatFunctionData>(*input.bind_data).roles;
  if (roles.empty()) {
    return nullptr;
  }
  auto stats = ListStats::CreateEmpty(input.expr.GetReturnType());
  for (idx_t i = 0; i < roles.size(); i++) {
    if (roles[i] == ListConcatRole::List) {
      stats.Merge(input.child_stats[i]);
    } else {
      stats.SetHasNoNull();
      ListStats::GetChildStats(stats).Merge(input.child_stats[i]);
    }
  }
  return stats.ToUnique();
}

}  // namespace

ScalarFunction ListConcatFun::GetFunction() {
  // The arguments and return types are set in the binder function.
  auto fun =
    ScalarFunction({}, LogicalType::LIST(LogicalType::ANY), ConcatFunction,
                   BindConcatFunction, ListConcatStats);
  fun.GetSignature().AddArgs("args", LogicalType::LIST(LogicalType::ANY));
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  fun.SetInitStateCallback(InitConcatState);
  return fun;
}

// the concat operator and concat function have different behavior regarding
// NULLs this is strange but seems consistent with postgresql and mysql (sqlite
// does not support the concat function, only the concat operator)

// the concat operator behaves as one would expect: any NULL value present
// results in a NULL i.e. NULL || 'hello' = NULL the concat function, however,
// treats NULL values as an empty string i.e. concat(NULL, 'hello') = 'hello'
ScalarFunction ConcatFun::GetFunction() {
  ScalarFunction concat = ScalarFunction("concat", {}, LogicalType::ANY,
                                         ConcatFunction, BindConcatFunction);
  concat.GetSignature().AddParameter("value", LogicalType::ANY);
  concat.GetSignature().AddArgs("args", LogicalType::ANY);
  concat.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  concat.SetInitStateCallback(InitConcatState);
  return concat;
}

ScalarFunction ConcatOperatorFun::GetFunction() {
  ScalarFunction concat_op = ScalarFunction("||", {}, LogicalType::ANY,
                                            ConcatFunction, BindConcatOperator);
  concat_op.GetSignature()
    .AddParameter("arg1", LogicalType::ANY)
    .AddParameter("arg2", LogicalType::ANY)
    .AddArgs("args", LogicalType::ANY);
  concat_op.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  concat_op.SetInitStateCallback(InitConcatState);
  return concat_op;
}

}  // namespace duckdb
