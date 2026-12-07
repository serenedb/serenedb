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

#include "connector/functions/array.h"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <concepts>
#include <cstring>
#include <duckdb/common/number_text.hpp>
#include <duckdb/common/optional.hpp>
#include <duckdb/common/random_engine.hpp>
#include <duckdb/common/vector/list_vector.hpp>
#include <duckdb/common/vector/vector_iterator.hpp>
#include <duckdb/common/vector_operations/unary_executor.hpp>
#include <duckdb/function/scalar_function.hpp>
#include <duckdb/main/extension/extension_loader.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "connector/functions/random.h"

namespace sdb::connector {
namespace {

// Count nesting depth of LIST types at bind time.
int32_t CountListDepth(const duckdb::LogicalType& type) {
  int32_t depth = 0;
  auto* t = &type;
  while (t->id() == duckdb::LogicalTypeId::LIST) {
    ++depth;
    t = &duckdb::ListType::GetChildType(*t);
  }
  return depth;
}

struct SimpleIntBindData : public duckdb::FunctionData {
  int32_t ndims;

  explicit SimpleIntBindData(int32_t ndims) : ndims{ndims} {}

  duckdb::unique_ptr<duckdb::FunctionData> Copy() const final {
    return duckdb::make_uniq<SimpleIntBindData>(ndims);
  }

  bool Equals(const duckdb::FunctionData& other) const final {
    return ndims == other.Cast<SimpleIntBindData>().ndims;
  }
};

duckdb::unique_ptr<duckdb::FunctionData> ArrayDepthBind(
  duckdb::BindScalarFunctionInput& input) {
  const auto& type = input.GetArguments()[0]->GetReturnType();
  return duckdb::make_uniq<SimpleIntBindData>(CountListDepth(type));
}

void ArrayNdimsFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                        duckdb::Vector& result) {
  auto& bind_data = state.expr.Cast<duckdb::BoundFunctionExpression>()
                      .BindInfo()
                      ->Cast<SimpleIntBindData>();
  duckdb::UnaryExecutor::Execute<duckdb::list_entry_t, int32_t>(
    args.data[0], result, args.size(),
    [&](duckdb::list_entry_t list) -> duckdb::optional<int32_t> {
      // PG: empty array returns NULL
      if (list.length == 0) {
        return duckdb::nullopt;
      }
      return bind_data.ndims;
    });
}

void ArrayDimsFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                       duckdb::Vector& result) {
  auto& bind_data = state.expr.Cast<duckdb::BoundFunctionExpression>()
                      .BindInfo()
                      ->Cast<SimpleIntBindData>();
  auto ndims = bind_data.ndims;
  auto count = args.size();

  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  auto* result_data =
    duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result);
  auto& result_validity = duckdb::FlatVector::ValidityMutable(result);

  // Build UnifiedVectorFormat for each nesting level.
  // Level 0 = input vector, level 1 = its child, etc.
  std::vector<duckdb::UnifiedVectorFormat> formats(ndims);
  {
    auto* vec = &args.data[0];
    for (int32_t d = 0; d < ndims; d++) {
      vec->ToUnifiedFormat(count, formats[d]);
      if (d + 1 < ndims) {
        vec = &duckdb::ListVector::GetEntry(*vec);
      }
    }
  }

  for (duckdb::idx_t i = 0; i < count; i++) {
    auto idx = formats[0].sel->get_index(i);
    if (!formats[0].validity.RowIsValid(idx)) {
      result_validity.SetInvalid(i);
      continue;
    }

    auto& top_entry = formats[0].GetData<duckdb::list_entry_t>()[idx];
    if (top_entry.length == 0) {
      result_validity.SetInvalid(i);
      continue;
    }

    std::string dims;
    absl::StrAppend(&dims, "[1:", top_entry.length, "]");

    // Walk into first element of each deeper dimension
    auto child_idx = top_entry.offset;
    for (int32_t d = 1; d < ndims; d++) {
      auto mapped = formats[d].sel->get_index(child_idx);
      auto& entry = formats[d].GetData<duckdb::list_entry_t>()[mapped];
      absl::StrAppend(&dims, "[1:", entry.length, "]");
      child_idx = entry.offset;
    }

    result_data[i] = duckdb::StringVector::AddString(result, dims);
  }
}

void CheckPolymorphicType(const duckdb::LogicalType& type) {
  if (type.id() == duckdb::LogicalTypeId::SQLNULL) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG("could not determine polymorphic type because "
                            "input has type unknown"));
  }
}

constexpr int64_t kMaxArraySize = 134217727;
constexpr size_t kMaxArrayDims = 6;

size_t BoundDimensionCount(duckdb::BindScalarFunctionInput& input) {
  const auto* dims = input.GetArguments()[1].get();
  if (dims->IsFoldable() || dims->HasParameter()) {
    const auto value = input.GetConstant(1);
    if (value.IsNull()) {
      return 1;
    }
    const auto list =
      value.CastAs(input.GetClientContext(),
                   duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER));
    return std::max<size_t>(duckdb::ListValue::GetChildren(list).size(), 1);
  }
  while (duckdb::BoundCastExpression::IsCast(*dims)) {
    dims = &duckdb::BoundCastExpression::Child(
      dims->Cast<duckdb::BoundFunctionExpression>());
  }
  if (dims->GetExpressionClass() == duckdb::ExpressionClass::BOUND_FUNCTION) {
    const auto& function = dims->Cast<duckdb::BoundFunctionExpression>();
    if (function.Function().GetName().GetIdentifierName() == "list_value") {
      return std::max<size_t>(function.GetChildren().size(), 1);
    }
  }
  return 1;
}

duckdb::unique_ptr<duckdb::FunctionData> ArrayFillBind(
  duckdb::BindScalarFunctionInput& input) {
  const auto element = input.GetArguments()[0]->GetReturnType();
  CheckPolymorphicType(element);
  const auto ndims = BoundDimensionCount(input);
  if (ndims > kMaxArrayDims) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
      ERR_MSG("number of array dimensions (", ndims,
              ") exceeds the maximum allowed (", kMaxArrayDims, ")"));
  }
  auto type = element;
  for (size_t i = 0; i < ndims; ++i) {
    type = duckdb::LogicalType::LIST(type);
  }
  auto& function = input.GetBoundFunction();
  function.GetArguments()[0] = element;
  function.SetReturnType(type);
  return duckdb::make_uniq<SimpleIntBindData>(static_cast<int32_t>(ndims));
}

struct IntegerList {
  duckdb::UnifiedVectorFormat lists;
  duckdb::UnifiedVectorFormat values;

  IntegerList(const duckdb::Vector& vector, duckdb::idx_t count) {
    vector.ToUnifiedFormat(count, lists);
    duckdb::ListVector::GetChild(vector).ToUnifiedFormat(
      duckdb::ListVector::GetListSize(vector), values);
  }
};

void CheckDimensionsNotNull(const IntegerList& list, duckdb::idx_t row) {
  if (!list.lists.validity.RowIsValid(list.lists.sel->get_index(row))) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
      ERR_MSG("dimension array or low bound array cannot be null"));
  }
}

void ReadDimensions(const IntegerList& list, duckdb::idx_t row,
                    std::vector<int32_t>& out) {
  const auto index = list.lists.sel->get_index(row);
  const auto entry = list.lists.GetData<duckdb::list_entry_t>()[index];
  out.clear();
  for (auto i = entry.offset; i < entry.offset + entry.length; ++i) {
    const auto value = list.values.sel->get_index(i);
    if (!list.values.validity.RowIsValid(value)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                      ERR_MSG("dimension values cannot be null"));
    }
    out.push_back(list.values.GetData<int32_t>()[value]);
  }
}

[[noreturn]] void ThrowArrayTooLarge() {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
    ERR_MSG("array size exceeds the maximum allowed (", kMaxArraySize, ")"));
}

int64_t ArrayItemCount(std::span<const int32_t> dims) {
  int64_t items = dims.empty() ? 0 : 1;
  for (const auto dim : dims) {
    if (dim < 0) {
      ThrowArrayTooLarge();
    }
    items *= dim;
    if (items > kMaxArraySize) {
      ThrowArrayTooLarge();
    }
  }
  return items;
}

void FillEntries(duckdb::Vector& list, duckdb::list_entry_t* entries,
                 duckdb::idx_t count, std::span<const int32_t> dims,
                 const duckdb::Vector& value, duckdb::idx_t row,
                 std::vector<duckdb::sel_t>& indexes) {
  const auto length = static_cast<duckdb::idx_t>(dims.front());
  const auto offset = duckdb::ListVector::GetListSize(list);
  for (duckdb::idx_t i = 0; i < count; ++i) {
    entries[i] = {offset + i * length, length};
  }
  const auto total = count * length;
  if (dims.size() == 1) {
    indexes.assign(total, static_cast<duckdb::sel_t>(row));
    duckdb::ListVector::Append(
      list, value, duckdb::SelectionVector{indexes.data(), total}, total);
    return;
  }
  duckdb::ListVector::Reserve(list, offset + total);
  duckdb::ListVector::SetListSize(list, offset + total);
  auto& child = duckdb::ListVector::GetChildMutable(list);
  FillEntries(
    child,
    duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(child) + offset,
    total, dims.subspan(1), value, row, indexes);
}

void ArrayFillFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                       duckdb::Vector& result) {
  const auto ndims =
    static_cast<size_t>(state.expr.Cast<duckdb::BoundFunctionExpression>()
                          .BindInfo()
                          ->Cast<SimpleIntBindData>()
                          .ndims);
  const auto count = args.size();
  const IntegerList dims_list{args.data[1], count};
  std::optional<IntegerList> lbs_list;
  if (args.ColumnCount() > 2) {
    lbs_list.emplace(args.data[2], count);
  }
  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  auto* entries =
    duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(result);
  std::vector<int32_t> dims;
  std::vector<int32_t> lbs;
  std::vector<duckdb::sel_t> indexes;
  for (duckdb::idx_t row = 0; row < count; ++row) {
    CheckDimensionsNotNull(dims_list, row);
    if (lbs_list) {
      CheckDimensionsNotNull(*lbs_list, row);
    }
    ReadDimensions(dims_list, row, dims);
    lbs.assign(dims.size(), 1);
    if (lbs_list) {
      ReadDimensions(*lbs_list, row, lbs);
      if (lbs.size() != dims.size()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_ARRAY_SUBSCRIPT_ERROR),
                        ERR_MSG("wrong number of array subscripts"),
                        ERR_DETAIL("Low bound array has different size than "
                                   "dimensions array."));
      }
    }
    const auto items = ArrayItemCount(dims);
    for (size_t i = 0; i < dims.size(); ++i) {
      if (static_cast<int64_t>(dims[i]) + lbs[i] >
          std::numeric_limits<int32_t>::max()) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                        ERR_MSG("array lower bound is too large: ", lbs[i]));
      }
    }
    if (items == 0) {
      entries[row] = {duckdb::ListVector::GetListSize(result), 0};
      continue;
    }
    if (absl::c_any_of(lbs, [](int32_t lb) { return lb != 1; })) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("array lower bounds other than 1 are not "
                              "supported"));
    }
    if (dims.size() != ndims) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("array_fill() cannot produce ", dims.size(),
                " dimensions where the query expects ", ndims),
        ERR_HINT("Pass the dimensions as a constant or an ARRAY[...] "
                 "constructor."));
    }
    FillEntries(result, entries + row, 1, dims, args.data[0], row, indexes);
  }
}

duckdb::unique_ptr<duckdb::FunctionData> ShuffleBind(
  duckdb::BindScalarFunctionInput& input) {
  const auto type = input.GetArguments()[0]->GetReturnType();
  CheckPolymorphicType(type);
  auto& function = input.GetBoundFunction();
  function.GetArguments()[0] = type;
  function.SetReturnType(type);
  return nullptr;
}

void ShuffleFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                     duckdb::Vector& result) {
  auto& random = duckdb::ExecuteFunctionState::GetFunctionState(state)
                   ->Cast<RandomState>()
                   .random;
  const auto count = args.size();
  duckdb::UnifiedVectorFormat lists;
  args.data[0].ToUnifiedFormat(count, lists);
  std::optional<duckdb::VectorIterator<int32_t>> samples;
  if (args.ColumnCount() > 1) {
    samples.emplace(args.data[1]);
  }
  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  auto* entries =
    duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(result);
  auto& validity = duckdb::FlatVector::ValidityMutable(result);
  std::vector<duckdb::sel_t> indexes;
  auto offset = duckdb::ListVector::GetListSize(result);
  for (duckdb::idx_t row = 0; row < count; ++row) {
    const auto index = lists.sel->get_index(row);
    if (!lists.validity.RowIsValid(index) ||
        (samples && !(*samples)[row].IsValid())) {
      validity.SetInvalid(row);
      continue;
    }
    const auto entry = lists.GetData<duckdb::list_entry_t>()[index];
    auto picks = entry.length;
    if (samples) {
      const auto sample = (*samples)[row].GetValue();
      if (sample < 0 || static_cast<duckdb::idx_t>(sample) > entry.length) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("sample size must be between 0 and ", entry.length));
      }
      picks = static_cast<duckdb::idx_t>(sample);
    }
    const auto first = indexes.size();
    for (auto i = entry.offset; i < entry.offset + entry.length; ++i) {
      indexes.push_back(static_cast<duckdb::sel_t>(i));
    }
    const auto items = std::span{indexes}.subspan(first);
    for (duckdb::idx_t i = 0; i < picks; ++i) {
      const auto j = i + random.NextRandomInteger(
                           0, static_cast<uint32_t>(entry.length - i));
      std::swap(items[i], items[j]);
    }
    indexes.resize(first + picks);
    entries[row] = {offset, picks};
    offset += picks;
  }
  duckdb::ListVector::Append(
    result, duckdb::ListVector::GetChild(args.data[0]),
    duckdb::SelectionVector{indexes.data(), indexes.size()}, indexes.size());
}

duckdb::unique_ptr<duckdb::FunctionData> ArrayToStringBind(
  duckdb::BindScalarFunctionInput& input) {
  const auto* type = &input.GetArguments()[0]->GetReturnType();
  if (type->id() == duckdb::LogicalTypeId::UNKNOWN) {
    throw duckdb::ParameterNotResolvedException();
  }
  int32_t depth = 0;
  for (;;) {
    if (depth != 0 && type->HasAlias()) {
      break;
    }
    if (type->id() == duckdb::LogicalTypeId::LIST) {
      type = &duckdb::ListType::GetChildType(*type);
    } else if (type->id() == duckdb::LogicalTypeId::ARRAY) {
      type = &duckdb::ArrayType::GetChildType(*type);
    } else {
      break;
    }
    ++depth;
  }
  duckdb::LogicalType values{duckdb::LogicalType::VARCHAR};
  if (depth == 1 && !type->HasAlias()) {
    switch (type->id()) {
      case duckdb::LogicalTypeId::TINYINT:
      case duckdb::LogicalTypeId::SMALLINT:
      case duckdb::LogicalTypeId::INTEGER:
      case duckdb::LogicalTypeId::UTINYINT:
      case duckdb::LogicalTypeId::USMALLINT:
        values = duckdb::LogicalType::INTEGER;
        break;
      case duckdb::LogicalTypeId::BIGINT:
      case duckdb::LogicalTypeId::UINTEGER:
        values = duckdb::LogicalType::BIGINT;
        break;
      default:
        break;
    }
  }
  depth = std::max(depth, 1);
  for (int32_t level = 0; level < depth; ++level) {
    values = duckdb::LogicalType::LIST(values);
  }
  input.GetBoundFunction().GetArguments()[0] = std::move(values);
  return duckdb::make_uniq<SimpleIntBindData>(depth);
}

constexpr size_t kPadding =
  std::max<size_t>(duckdb::string_t::INLINE_LENGTH, sizeof(uint64_t));
constexpr size_t kMaxBound = 1 << 16;

[[gnu::always_inline]] inline char* CopyText(char* out, std::string_view text,
                                             bool padded) {
  if (padded && text.size() <= duckdb::string_t::INLINE_LENGTH) {
    std::memcpy(out, text.data(), duckdb::string_t::INLINE_LENGTH);
  } else {
    std::memcpy(out, text.data(), text.size());
  }
  return out + text.size();
}

[[gnu::always_inline]] inline char* CopyGlue(char* out, std::string_view glue,
                                             bool padded) {
  if (glue.size() == 1) {
    *out = glue.front();
    return out + 1;
  }
  return CopyText(out, glue, padded);
}

[[gnu::always_inline]] inline char* Reserve(duckdb::ArenaAllocator& arena,
                                            size_t size) {
  if (size > duckdb::string_t::MAX_STRING_SIZE) {
    duckdb::string_t::ThrowTooLarge(size);
  }
  return reinterpret_cast<char*>(arena.Allocate(size + kPadding));
}

struct TextLeaf {
  using Type = duckdb::string_t;

  static size_t Size(const duckdb::string_t& value) { return value.GetSize(); }

  [[gnu::always_inline]] static char* Write(const duckdb::string_t& value,
                                            char* out, bool padded) {
    return CopyText(out, {value.GetData(), value.GetSize()}, padded);
  }
};

template<typename T, typename Writer>
struct IntegerLeaf {
  using Type = T;

  static constexpr size_t kMaxSize =
    std::numeric_limits<T>::digits10 + 1 + !Writer::NON_NEGATIVE;

  [[gnu::always_inline]] static uint64_t Magnitude(T value) {
    if constexpr (Writer::NON_NEGATIVE) {
      return static_cast<std::make_unsigned_t<T>>(value);
    } else {
      return duckdb::NumberText::Magnitude(value);
    }
  }

  [[gnu::always_inline]] static size_t Size(T value) {
    size_t size = duckdb::NumberText::Digits(Magnitude(value));
    if constexpr (!Writer::NON_NEGATIVE) {
      size += value < 0;
    }
    return size;
  }

  [[gnu::always_inline]] static char* Write(T value, char* out, bool) {
    if constexpr (!Writer::NON_NEGATIVE) {
      *out = '-';
      out += value < 0;
    }
    const auto magnitude = Magnitude(value);
    return Writer::WriteUnsignedExact(
      magnitude, duckdb::NumberText::Digits(magnitude), out);
  }
};

template<typename Leaf>
struct LeafSizes {
  size_t null_size;
  size_t size = 0;
  size_t values = 0;

  [[gnu::always_inline]] void Value(const typename Leaf::Type& value) {
    size += Leaf::Size(value);
    ++values;
  }

  [[gnu::always_inline]] void Null() {
    size += null_size;
    ++values;
  }
};

template<typename Leaf>
struct LeafWriter {
  char* out;
  std::string_view glue;
  std::string_view null_text;
  bool padded;
  bool glued = false;

  [[gnu::always_inline]] void Glue() {
    if (std::exchange(glued, true)) {
      out = CopyGlue(out, glue, padded);
    }
  }

  [[gnu::always_inline]] void Value(const typename Leaf::Type& value) {
    Glue();
    out = Leaf::Write(value, out, padded);
  }

  [[gnu::always_inline]] void Null() {
    Glue();
    out = CopyText(out, null_text, padded);
  }
};

[[gnu::always_inline]] inline bool RowIsValid(const duckdb::validity_t* nulls,
                                              duckdb::idx_t index) {
  return (nulls[index / duckdb::ValidityMask::BITS_PER_VALUE] >>
            (index % duckdb::ValidityMask::BITS_PER_VALUE) &
          1) != 0;
}

template<typename T>
struct Values {
  const T* data = nullptr;
  const duckdb::sel_t* rows = nullptr;
  const duckdb::validity_t* nulls = nullptr;

  Values() = default;

  explicit Values(const duckdb::UnifiedVectorFormat& format)
    : data{format.GetData<T>()},
      rows{format.sel->data()},
      nulls{format.validity.GetData()} {}

  [[gnu::always_inline]] duckdb::idx_t Index(duckdb::idx_t row) const {
    return rows ? rows[row] : row;
  }

  [[gnu::always_inline]] bool IsValid(duckdb::idx_t index) const {
    return !nulls || RowIsValid(nulls, index);
  }
};

template<typename T, typename Visit>
[[gnu::always_inline]] inline void VisitValues(const Values<T>& leaves,
                                               bool null_text,
                                               duckdb::list_entry_t entry,
                                               Visit& visit) {
  const auto end = entry.offset + entry.length;
#pragma clang loop vectorize(disable)
  for (auto i = entry.offset; i < end; ++i) {
    if (leaves.IsValid(i)) {
      visit.Value(leaves.data[i]);
    } else if (null_text) {
      visit.Null();
    }
  }
}

template<typename Visit>
void VisitLeaves(std::span<const duckdb::UnifiedVectorFormat> lists,
                 const Values<duckdb::string_t>& leaves, bool null_text,
                 duckdb::list_entry_t entry, Visit& visit) {
  if (lists.empty()) {
    VisitValues(leaves, null_text, entry, visit);
    return;
  }
  const auto* entries = lists.front().GetData<duckdb::list_entry_t>();
  const auto end = entry.offset + entry.length;
  for (auto i = entry.offset; i < end; ++i) {
    const auto index = lists.front().sel->get_index(i);
    if (lists.front().validity.RowIsValid(index)) {
      VisitLeaves(lists.subspan(1), leaves, null_text, entries[index], visit);
    }
  }
}

struct ArrayToStringInput {
  duckdb::idx_t count;
  duckdb::UnifiedVectorFormat lists;
  std::vector<duckdb::UnifiedVectorFormat> inner;
  duckdb::UnifiedVectorFormat leaves;
  duckdb::idx_t leaf_count;
  duckdb::UnifiedVectorFormat glues;
  std::optional<duckdb::UnifiedVectorFormat> null_texts;
  bool plain;
  bool nullable;
};

template<typename Leaf, bool Nullable>
[[gnu::always_inline]] inline void JoinPlainRows(
  const ArrayToStringInput& input, duckdb::Vector& result) {
  auto* texts = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result);
  auto& validity = duckdb::FlatVector::ValidityMutable(result);
  auto& arena = duckdb::StringVector::GetStringHeap(result).GetAllocator();
  const Values<duckdb::list_entry_t> lists{input.lists};
  const auto* leaves = input.leaves.GetData<typename Leaf::Type>();
  const auto* nulls = input.leaves.validity.GetData();
  const auto valid = [&](const typename Leaf::Type* value) {
    return !Nullable || RowIsValid(nulls, value - leaves);
  };
  const auto& separator = input.glues.GetData<duckdb::string_t>()[0];
  const std::string_view glue{separator.GetData(), separator.GetSize()};
  uint64_t padded_glue = 0;
  std::memcpy(&padded_glue, glue.data(), glue.size());
  std::optional<std::string_view> null_text;
  if (Nullable && input.null_texts &&
      input.null_texts->validity.RowIsValid(0)) {
    const auto& text = input.null_texts->GetData<duckdb::string_t>()[0];
    null_text.emplace(text.GetData(), text.GetSize());
  }
  const duckdb::string_t empty{"", 0};
  for (duckdb::idx_t row = 0; row < input.count; ++row) {
    const auto index = lists.Index(row);
    if (!lists.IsValid(index)) {
      validity.SetInvalid(row);
      continue;
    }
    auto& text = texts[row];
    const auto entry = lists.data[index];
    if (entry.length == 0) {
      text = empty;
      continue;
    }
    const auto* values = leaves + entry.offset;
    const auto* end = values + entry.length;
    size_t size = 0;
    if constexpr (!Nullable && requires { Leaf::kMaxSize; }) {
      const auto glues = (entry.length - 1) * glue.size();
      if (entry.length + glues > duckdb::string_t::INLINE_LENGTH) {
        size = entry.length * Leaf::kMaxSize + glues;
      }
    }
    if (size == 0 || size > kMaxBound) {
      size = 0;
      size_t count = 0;
#pragma clang loop vectorize(disable)
      for (const auto* value = values; value != end; ++value) {
        if (valid(value)) {
          size += Leaf::Size(*value);
          ++count;
        } else if (null_text) {
          size += null_text->size();
          ++count;
        }
      }
      if (count > 1) {
        size += (count - 1) * glue.size();
      }
      if (size <= duckdb::string_t::INLINE_LENGTH) {
        text = duckdb::string_t{static_cast<uint32_t>(size)};
        auto* out = text.GetDataWriteable();
        for (const auto* value = values; count != 0; ++value) {
          if (valid(value)) {
            out = Leaf::Write(*value, out, false);
          } else if (null_text) {
            out = CopyText(out, *null_text, false);
          } else {
            continue;
          }
          if (--count != 0) {
            out = CopyGlue(out, glue, false);
          }
        }
        continue;
      }
    }
    auto* begin = Reserve(arena, size);
    auto* out = begin;
    for (const auto* value = values; value != end; ++value) {
      if (valid(value)) {
        out = Leaf::Write(*value, out, true);
      } else if (null_text) {
        out = CopyText(out, *null_text, true);
      } else {
        continue;
      }
      std::memcpy(out, &padded_glue, sizeof(padded_glue));
      out += glue.size();
    }
    const auto length = static_cast<uint32_t>(out - glue.size() - begin);
    arena.ShrinkHead(size + kPadding - length);
    text = duckdb::string_t{length};
    text.SetPointer(begin);
    std::memcpy(text.GetPrefixWriteable(), begin,
                duckdb::string_t::PREFIX_LENGTH);
  }
}

template<typename Leaf>
[[gnu::always_inline]] inline void JoinRows(const ArrayToStringInput& input,
                                            duckdb::Vector& result) {
  auto* texts = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result);
  auto& validity = duckdb::FlatVector::ValidityMutable(result);
  auto& arena = duckdb::StringVector::GetStringHeap(result).GetAllocator();
  const Values<duckdb::list_entry_t> lists{input.lists};
  const Values<duckdb::string_t> glues{input.glues};
  const auto null_texts = input.null_texts
                            ? Values<duckdb::string_t>{*input.null_texts}
                            : Values<duckdb::string_t>{};
  const Values<typename Leaf::Type> leaves{input.leaves};
  const duckdb::string_t empty{"", 0};
  for (duckdb::idx_t row = 0; row < input.count; ++row) {
    const auto index = lists.Index(row);
    const auto glue_index = glues.Index(row);
    if (!lists.IsValid(index) || !glues.IsValid(glue_index)) {
      validity.SetInvalid(row);
      continue;
    }
    auto& text = texts[row];
    const auto entry = lists.data[index];
    if (entry.length == 0) {
      text = empty;
      continue;
    }
    std::string_view null_text;
    bool has_null_text = false;
    if (null_texts.data) {
      const auto null_index = null_texts.Index(row);
      if (null_texts.IsValid(null_index)) {
        has_null_text = true;
        null_text = {null_texts.data[null_index].GetData(),
                     null_texts.data[null_index].GetSize()};
      }
    }
    const auto visit = [&](auto& visitor) __attribute__((always_inline)) {
      if constexpr (std::same_as<Leaf, TextLeaf>) {
        if (!input.inner.empty()) {
          VisitLeaves(input.inner, leaves, has_null_text, entry, visitor);
          return;
        }
      }
      VisitValues(leaves, has_null_text, entry, visitor);
    };
    LeafSizes<Leaf> sizes{null_text.size()};
    visit(sizes);
    const std::string_view glue{glues.data[glue_index].GetData(),
                                glues.data[glue_index].GetSize()};
    auto size = sizes.size;
    if (sizes.values > 1) {
      size += (sizes.values - 1) * glue.size();
    }
    const auto inlined = size <= duckdb::string_t::INLINE_LENGTH;
    char* out;
    if (inlined) {
      text = duckdb::string_t{static_cast<uint32_t>(size)};
      out = text.GetDataWriteable();
    } else {
      out = Reserve(arena, size);
    }
    LeafWriter<Leaf> writer{out, glue, null_text, !inlined};
    visit(writer);
    if (!inlined) {
      arena.ShrinkHead(kPadding);
      text = duckdb::string_t{out, static_cast<uint32_t>(size)};
    }
  }
}

template<typename T>
void JoinIntegers(const ArrayToStringInput& input, duckdb::Vector& result) {
  if (!input.plain) {
    duckdb::NumberText::WithIntegers<T>(
      {.mixed = true, .non_negative = false},
      [&](auto writer) __attribute__((always_inline)) {
        JoinRows<IntegerLeaf<T, decltype(writer)>>(input, result);
      });
    return;
  }
  const auto* leaves = input.leaves.GetData<T>();
  const auto sample =
    std::min(input.leaf_count, duckdb::NumberText::SHAPE_SAMPLE);
  auto choice =
    duckdb::NumberText::ChooseIntegers<T>(sample, [&](duckdb::idx_t i) {
      return input.leaves.validity.RowIsValid(i) ? leaves[i] : T();
    });
  if (input.nullable) {
    choice.non_negative = false;
    duckdb::NumberText::WithIntegers<T>(
      choice, [&](auto writer) __attribute__((always_inline)) {
        JoinPlainRows<IntegerLeaf<T, decltype(writer)>, true>(input, result);
      });
    return;
  }
  if (choice.non_negative) {
    T signs = 0;
    for (auto i = sample; i < input.leaf_count; ++i) {
      signs |= leaves[i];
    }
    choice.non_negative = signs >= 0;
  }
  duckdb::NumberText::WithIntegers<T>(
    choice, [&](auto writer) __attribute__((always_inline)) {
      JoinPlainRows<IntegerLeaf<T, decltype(writer)>, false>(input, result);
    });
}

void ArrayToStringFunction(duckdb::DataChunk& args,
                           duckdb::ExpressionState& state,
                           duckdb::Vector& result) {
  const auto depth =
    static_cast<size_t>(state.expr.Cast<duckdb::BoundFunctionExpression>()
                          .BindInfo()
                          ->Cast<SimpleIntBindData>()
                          .ndims);
  ArrayToStringInput input;
  input.count = args.size();
  args.data[0].ToUnifiedFormat(input.lists);
  input.inner.resize(depth - 1);
  auto* vector = &args.data[0];
  for (auto& format : input.inner) {
    vector = &duckdb::ListVector::GetChildMutable(*vector);
    vector->ToUnifiedFormat(format);
  }
  input.leaf_count = duckdb::ListVector::GetListSize(*vector);
  auto& leaves = duckdb::ListVector::GetChildMutable(*vector);
  leaves.Flatten();
  leaves.ToUnifiedFormat(input.leaves);
  args.data[1].ToUnifiedFormat(input.glues);
  if (args.ColumnCount() > 2) {
    args.data[2].ToUnifiedFormat(input.null_texts.emplace());
  }
  const Values<duckdb::list_entry_t> lists{input.lists};
  duckdb::idx_t row = 0;
  for (; row < input.count; ++row) {
    const auto index = lists.Index(row);
    if (!lists.IsValid(index) || lists.data[index].length != 0) {
      break;
    }
  }
  if (row == input.count && !input.glues.validity.CanHaveNull()) {
    result.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
    *duckdb::ConstantVector::GetData<duckdb::string_t>(result) =
      duckdb::string_t{"", 0};
    return;
  }
  const auto constant = [&](duckdb::idx_t i) {
    return args.data[i].GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR;
  };
  input.plain =
    depth == 1 && constant(1) && input.glues.validity.RowIsValid(0) &&
    input.glues.GetData<duckdb::string_t>()[0].GetSize() <= sizeof(uint64_t) &&
    (!input.null_texts || constant(2));
  input.nullable = !input.leaves.validity.CheckAllValid(input.leaf_count);
  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  switch (duckdb::ListType::GetChildType(args.data[0].GetType()).id()) {
    case duckdb::LogicalTypeId::INTEGER:
      JoinIntegers<int32_t>(input, result);
      break;
    case duckdb::LogicalTypeId::BIGINT:
      JoinIntegers<int64_t>(input, result);
      break;
    default:
      if (!input.plain) {
        JoinRows<TextLeaf>(input, result);
      } else if (input.nullable) {
        JoinPlainRows<TextLeaf, true>(input, result);
      } else {
        JoinPlainRows<TextLeaf, false>(input, result);
      }
      break;
  }
  if (args.AllConstant()) {
    result.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
  }
}

}  // namespace

void RegisterPgArrayFunctions(duckdb::DatabaseInstance& db) {
  duckdb::ExtensionLoader loader{db, "serenedb"};

  auto list_any = duckdb::LogicalType::LIST(duckdb::LogicalType::ANY);

  duckdb::ScalarFunction array_ndims{
    "array_ndims",
    {
      list_any,
    },
    duckdb::LogicalType::INTEGER,
    ArrayNdimsFunction,
    ArrayDepthBind,
  };
  loader.RegisterFunction(array_ndims);

  duckdb::ScalarFunction array_dims{
    "array_dims",
    {
      list_any,
    },
    duckdb::LogicalType::VARCHAR,
    ArrayDimsFunction,
    ArrayDepthBind,
  };
  loader.RegisterFunction(array_dims);

  {
    const auto int_list =
      duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
    duckdb::ScalarFunctionSet set{"array_fill"};
    for (const auto& arguments :
         {duckdb::vector<duckdb::LogicalType>{duckdb::LogicalType::ANY,
                                              int_list},
          duckdb::vector<duckdb::LogicalType>{duckdb::LogicalType::ANY,
                                              int_list, int_list}}) {
      duckdb::ScalarFunction function{set.name, arguments, list_any,
                                      ArrayFillFunction, ArrayFillBind};
      function.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
      set.AddFunction(std::move(function));
    }
    set.SetFallible();
    loader.RegisterFunction(set);
  }

  {
    duckdb::ScalarFunctionSet set{"array_to_string"};
    for (const auto& arguments : {duckdb::vector<duckdb::LogicalType>{
                                    list_any, duckdb::LogicalType::VARCHAR},
                                  duckdb::vector<duckdb::LogicalType>{
                                    list_any, duckdb::LogicalType::VARCHAR,
                                    duckdb::LogicalType::VARCHAR}}) {
      duckdb::ScalarFunction function{set.name, arguments,
                                      duckdb::LogicalType::VARCHAR,
                                      ArrayToStringFunction, ArrayToStringBind};
      function.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
      set.AddFunction(std::move(function));
    }
    loader.RegisterFunction(set);
  }

  for (auto function : {
         duckdb::ScalarFunction{"array_shuffle",
                                {list_any},
                                list_any,
                                ShuffleFunction,
                                ShuffleBind,
                                nullptr,
                                InitRandomState},
         duckdb::ScalarFunction{"array_sample",
                                {list_any, duckdb::LogicalType::INTEGER},
                                list_any,
                                ShuffleFunction,
                                ShuffleBind,
                                nullptr,
                                InitRandomState},
       }) {
    function.SetVolatile();
    function.SetFallible();
    loader.RegisterFunction(std::move(function));
  }
}

}  // namespace sdb::connector
