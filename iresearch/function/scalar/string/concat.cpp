////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

#include <array>
#include <bit>
#include <memory>
#include <span>
#include <variant>
#include <vector>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/common/vector_operations/binary_executor.hpp"
#include "iresearch/common/vector_operations/vector_operations.hpp"
#include "iresearch/function/builtin_function_lookup.hpp"
#include "iresearch/function/scalar/string_functions.hpp"
#include "iresearch/pg/types/mapping.hpp"
#include "iresearch/pg/types/range.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

enum class ListConcatRole : uint8_t {
  List,
  Row,
  Value,
};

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

template<idx_t kSize>
constexpr idx_t kBlockValues = 64 / kSize;

struct ListConcatInput {
  ListConcatInput(const Vector& input, ListConcatRole role, idx_t count)
    : values(Vector::Ref(
        role == ListConcatRole::List ? ListVector::GetChild(input) : input)),
      role(role) {
    input.ToUnifiedFormat(rows);
    values.ToUnifiedFormat(elements);
    if (role == ListConcatRole::Value) {
      total = count;
      return;
    }
    const auto* lists = UnifiedVectorFormat::GetDataUnsafe<list_entry_t>(rows);
    if (role == ListConcatRole::List && !rows.sel->IsSet() &&
        rows.validity.CannotHaveNull()) {
      ranges = lists;
    } else {
      picked = std::make_unique_for_overwrite<list_entry_t[]>(count);
      ranges = picked.get();
      const bool has_lengths = rows.physical_type == PhysicalType::LIST;
      for (idx_t row = 0; row < count; ++row) {
        const auto index = rows.sel->get_index(row);
        if (!rows.validity.RowIsValid(index)) {
          picked[row] = {0, 0};
        } else if (role == ListConcatRole::List) {
          picked[row] = lists[index];
        } else {
          picked[row] = {row, !has_lengths || lists[index].length ? 1U : 0U};
        }
      }
    }
    for (idx_t row = 0; row < count; ++row) {
      total += ranges[row].length;
    }
  }

  Vector values;
  UnifiedVectorFormat rows;
  UnifiedVectorFormat elements;
  std::unique_ptr<list_entry_t[]> picked;
  const list_entry_t* ranges = nullptr;
  idx_t total = 0;
  ListConcatRole role;
  std::array<data_t, 128> padded;
};

using ListConcatInputs = std::vector<ListConcatInput>;

list_entry_t RangeOf(const ListConcatInput& input, idx_t row) {
  return input.role == ListConcatRole::Value ? list_entry_t{row, 1}
                                             : input.ranges[row];
}

template<idx_t kSize>
struct ListValues {
  const list_entry_t* ranges;
  const_data_ptr_t data;
  idx_t block_end;
};

template<idx_t kSize>
struct SingleValues {
  const sel_t* rows;
  const_data_ptr_t data;
};

template<idx_t kSize>
using ConcatValues = std::variant<ListValues<kSize>, SingleValues<kSize>>;

template<idx_t kSize>
idx_t CopyRow(const ListValues<kSize>& values, idx_t row, data_ptr_t target) {
  constexpr auto kBlock = kBlockValues<kSize>;
  const auto [offset, length] = values.ranges[row];
  const auto* source = values.data + offset * kSize;
  if (offset >= values.block_end) [[unlikely]] {
    memcpy(target, source, length * kSize);
    return length;
  }
  memcpy(target, source, kBlock * kSize);
  if (length > kBlock) [[unlikely]] {
    memcpy(target + kBlock * kSize, source + kBlock * kSize,
           (length - kBlock) * kSize);
  }
  return length;
}

template<idx_t kSize>
idx_t CopyRow(const SingleValues<kSize>& values, idx_t row, data_ptr_t target) {
  memcpy(target, values.data + (values.rows ? values.rows[row] : row) * kSize,
         kSize);
  return 1;
}

template<idx_t kSize>
idx_t CopyRow(std::span<const ConcatValues<kSize>> sources, idx_t row,
              data_ptr_t target) {
  idx_t length = 0;
  for (const auto& source : sources) {
    length += std::visit(
      [&](const auto& values) {
        return CopyRow<kSize>(values, row, target + length * kSize);
      },
      source);
  }
  return length;
}

template<idx_t kSize, typename... Sources>
void CopyRows(idx_t count, Vector& result, const Sources... sources) {
  auto* const lists = FlatVector::GetDataMutable<list_entry_t>(result);
  auto* const target =
    FlatVector::GetDataMutable(ListVector::GetChildMutable(result));
  auto offset = ListVector::GetListSize(result);
  for (idx_t row = 0; row < count; ++row) {
    const auto begin = offset;
    ((offset += CopyRow<kSize>(sources, row, target + offset * kSize)), ...);
    lists[row] = {begin, offset - begin};
  }
}

template<idx_t kSize>
ConcatValues<kSize> SourceOf(ListConcatInput& input) {
  constexpr auto kBlock = kBlockValues<kSize>;
  auto& elements = input.elements;
  if (input.role == ListConcatRole::Value) {
    return SingleValues<kSize>{elements.sel->data(), elements.data};
  }
  if (elements.sel->IsSet()) {
    input.values.Flatten();
    input.values.ToUnifiedFormat(elements);
  }
  const auto size = input.values.size();
  if (size >= kBlock) {
    return ListValues<kSize>{input.ranges, elements.data, size - kBlock + 1};
  }
  static_assert(sizeof(input.padded) == 2 * kBlock * kSize);
  if (size) {
    memcpy(input.padded.data(), elements.data, size * kSize);
  }
  return ListValues<kSize>{input.ranges, input.padded.data(), kBlock};
}

template<idx_t kSize>
void AppendFixedSize(ListConcatInputs& inputs, idx_t count, idx_t total,
                     Vector& result) {
  const auto size = ListVector::GetListSize(result) + total;
  ListVector::Reserve(result, size + kBlockValues<kSize>);
  if (inputs.size() == 2) {
    std::visit(
      [&](const auto&... pair) { CopyRows<kSize>(count, result, pair...); },
      SourceOf<kSize>(inputs[0]), SourceOf<kSize>(inputs[1]));
  } else {
    std::vector<ConcatValues<kSize>> sources;
    sources.reserve(inputs.size());
    for (auto& input : inputs) {
      sources.push_back(SourceOf<kSize>(input));
    }
    CopyRows<kSize>(count, result,
                    std::span<const ConcatValues<kSize>>{sources});
  }
  ListVector::SetListSize(result, size);
}

void CopyNulls(const ListConcatInputs& inputs, idx_t count, Vector& result) {
  constexpr auto kBits = ValidityMask::BITS_PER_VALUE;
  const auto* lists = FlatVector::GetData<list_entry_t>(result);
  auto& validity =
    FlatVector::ValidityMutable(ListVector::GetChildMutable(result));
  for (idx_t row = 0; row < count; ++row) {
    auto target = lists[row].offset;
    for (const auto& input : inputs) {
      const auto& elements = input.elements;
      const auto [offset, length] = RangeOf(input, row);
      if (length && elements.validity.CanHaveNull()) {
        const auto begin = elements.sel->get_index(offset);
        const auto shift = begin % kBits;
        if (shift + length <= kBits) {
          const auto valid = elements.validity.GetData()[begin / kBits];
          irs::ForEachSetBit(
            ~(valid >> shift) & irs::TailMask(length),
            [&](uint32_t bit) { validity.SetInvalid(target + bit); });
        } else {
          validity.SliceInPlace(elements.validity, target, begin, length);
        }
      }
      target += length;
    }
  }
}

void AppendNested(const ListConcatInputs& inputs, idx_t count, idx_t total,
                  Vector& result) {
  struct Taken {
    SelectionVector rows;
    idx_t begin;
    idx_t count = 0;
  };
  auto offset = ListVector::GetListSize(result);
  const auto size = offset + total;
  ListVector::Reserve(result, size);
  SelectionVector order(size);
  for (idx_t i = 0; i < offset; ++i) {
    order.set_index(i, i);
  }
  std::vector<Taken> taken;
  taken.reserve(inputs.size());
  auto begin = offset;
  for (const auto& input : inputs) {
    taken.push_back({
      .rows = SelectionVector(input.total),
      .begin = begin,
    });
    begin += input.total;
  }
  auto* lists = FlatVector::GetDataMutable<list_entry_t>(result);
  for (idx_t row = 0; row < count; ++row) {
    const auto list_begin = offset;
    for (idx_t i = 0; i < inputs.size(); ++i) {
      const auto range = RangeOf(inputs[i], row);
      auto& source = taken[i];
      auto* const targets = order.data() + offset;
      auto* const rows = source.rows.data() + source.count;
      for (idx_t k = 0; k < range.length; ++k) {
        targets[k] = static_cast<sel_t>(source.begin + source.count + k);
        rows[k] = static_cast<sel_t>(range.offset + k);
      }
      source.count += range.length;
      offset += range.length;
    }
    lists[row] = {list_begin, offset - list_begin};
  }
  for (idx_t i = 0; i < inputs.size(); ++i) {
    ListVector::Append(result, inputs[i].values, taken[i].rows,
                       inputs[i].total);
  }
  if (total) {
    ListVector::GetChildMutable(result).Flatten(order, size);
  }
}

void ListConcatFunction(DataChunk& args, const ConcatFunctionData& info,
                        Vector& result) {
  const auto count = args.size();
  FlatVector::SetSize(result, count_t(count));

  ListConcatInputs inputs;
  inputs.reserve(args.ColumnCount());
  idx_t total = 0;
  for (idx_t i = 0; i < args.ColumnCount(); ++i) {
    total += inputs.emplace_back(args.data[i], info.roles[i], count).total;
  }

  // the || operator yields NULL when every input is NULL, while list_concat
  // skips NULLs
  if (info.is_operator && absl::c_all_of(inputs, [](const auto& input) {
        return input.role != ListConcatRole::Value &&
               input.rows.validity.CanHaveNull();
      })) {
    auto& validity = FlatVector::ValidityMutable(result);
    for (idx_t row = 0; row < count; ++row) {
      if (absl::c_none_of(inputs, [&](const auto& input) {
            return input.rows.validity.RowIsValid(
              input.rows.sel->get_index(row));
          })) {
        validity.SetInvalid(row);
      }
    }
  }

  const auto type = ListType::GetChildType(result.GetType()).InternalType();
  if (type != PhysicalType::VARCHAR && !TypeIsConstantSize(type)) {
    AppendNested(inputs, count, total, result);
    return;
  }
  switch (GetTypeIdSize(type)) {
    case 1:
      AppendFixedSize<1>(inputs, count, total, result);
      break;
    case 2:
      AppendFixedSize<2>(inputs, count, total, result);
      break;
    case 4:
      AppendFixedSize<4>(inputs, count, total, result);
      break;
    case 8:
      AppendFixedSize<8>(inputs, count, total, result);
      break;
    default:
      SDB_ASSERT(GetTypeIdSize(type) == 16);
      AppendFixedSize<16>(inputs, count, total, result);
      break;
  }
  if (absl::c_any_of(inputs, [](const auto& input) {
        return input.elements.validity.CanHaveNull();
      })) {
    CopyNulls(inputs, count, result);
  }
  if (type == PhysicalType::VARCHAR) {
    for (const auto& input : inputs) {
      StringVector::AddHeapReference(ListVector::GetChildMutable(result),
                                     input.values);
    }
  }
}

void ConcatFunction(DataChunk& args, ExpressionState& state, Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& info = downCast<ConcatFunctionData>(*func_expr.BindInfo());
  if (info.return_type.id() == LogicalTypeId::SQLNULL) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
    return;
  }
  if (info.return_type.id() == LogicalTypeId::LIST) {
    return ListConcatFunction(args, info, result);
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
  if (!IsStringLiteral(*quoted) || !ArrayDimensions(array_type)) {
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

std::unique_ptr<FunctionData> BindListConcat(
  ClientContext& context, BoundScalarFunction& bound_function,
  std::vector<std::unique_ptr<Expression>>& arguments, bool is_operator) {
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
    return is_operator ? ListConcatRole::Value : ListConcatRole::List;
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
      throw ParameterNotResolvedException();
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
        throw BinderException(
          *arg,
          "Cannot concatenate lists of types %s[] and %s[] - "
          "an explicit cast is required",
          child_type.ToString(), next_type.ToString());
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
    throw BinderException(
      *arg, "Cannot concatenate types %s - an explicit cast is required",
      type_list);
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

std::unique_ptr<FunctionData> BindConcatFunctionInternal(
  ClientContext& context, BoundScalarFunction& bound_function,
  std::vector<std::unique_ptr<Expression>>& arguments, bool is_operator) {
  bool list_concat = false;
  bool all_null = true;
  bool has_unknown = false;
  bool has_blob = false;
  // blob concat is only supported for the concat operator - regular concat
  // converts to varchar
  bool all_blob = is_operator ? true : false;
  for (auto& arg : arguments) {
    if (arg->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
      has_unknown = true;
      all_null = false;
      continue;
    }
    if (IsStringLiteral(*arg)) {
      all_null = false;
      continue;
    }
    if (IsJoinedAsList(bound_function, arg->GetReturnType(), is_operator)) {
      list_concat = true;
    }
    if (arg->GetReturnType().id() == LogicalTypeId::BLOB) {
      has_blob = true;
    } else {
      all_blob = false;
    }
    if (arg->GetReturnType().id() != LogicalTypeId::SQLNULL) {
      all_null = false;
    }
  }
  if (list_concat) {
    if (has_unknown) {
      throw ParameterNotResolvedException();
    }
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
  auto return_type =
    all_blob && has_blob ? LogicalType::BLOB : LogicalType::VARCHAR;

  // we can now assume that the input is a string or castable to a string
  SetArgumentType(bound_function, return_type);
  return std::make_unique<ConcatFunctionData>(bound_function.GetReturnType(),
                                              is_operator);
}

std::unique_ptr<FunctionData> BindConcatFunction(
  BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  return BindConcatFunctionInternal(context, bound_function, arguments, false);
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
  auto& child_stats = input.child_stats;
  auto stats = child_stats[0].ToUnique();
  for (idx_t i = 1; i < child_stats.size(); i++) {
    stats->Merge(child_stats[i]);
  }
  return stats;
}

}  // namespace

ScalarFunction ListConcatFun::GetFunction() {
  // The arguments and return types are set in the binder function.
  auto fun =
    ScalarFunction({}, LogicalType::LIST(LogicalType::ANY), ConcatFunction,
                   BindConcatFunction, ListConcatStats);
  fun.GetSignature().AddArgs("args", LogicalType::LIST(LogicalType::ANY));
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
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
  return concat_op;
}

}  // namespace duckdb
