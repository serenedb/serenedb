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

#include "connector/functions/array.hpp"

#include <absl/algorithm/container.h>
#include <absl/numeric/int128.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <concepts>
#include <cstring>
#include <functional>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/common/number_text.hpp>
#include <iresearch/common/random_engine.hpp>
#include <iresearch/common/types/string_copy.hpp>
#include <iresearch/common/vector/list_vector.hpp>
#include <iresearch/common/vector/vector_iterator.hpp>
#include <iresearch/common/vector_operations/binary_executor.hpp>
#include <iresearch/common/vector_operations/unary_executor.hpp>
#include <iresearch/formats/text_rows.hpp>
#include <iresearch/function/built_in_functions.hpp>
#include <iresearch/function/function_binder.hpp>
#include <iresearch/function/scalar_function.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/dispatch.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <iresearch/utils/shared.hpp>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "connector/functions/random.hpp"

namespace sdb::connector {
namespace {

int32_t CountListDepth(const duckdb::LogicalType& type) {
  int32_t depth = 0;
  auto* t = &type;
  while (t->id() == duckdb::LogicalTypeId::LIST) {
    ++depth;
    t = &duckdb::ListType::GetChildType(*t);
    if (t->IsNamed()) {
      break;
    }
  }
  return depth;
}

struct SimpleIntBindData : public duckdb::FunctionData {
  int32_t ndims;

  explicit SimpleIntBindData(int32_t ndims) : ndims{ndims} {}

  std::unique_ptr<duckdb::FunctionData> Copy() const final {
    return std::make_unique<SimpleIntBindData>(ndims);
  }

  bool Equals(const duckdb::FunctionData& other) const final {
    return ndims == irs::utils::downCast<SimpleIntBindData>(other).ndims;
  }
};

std::unique_ptr<duckdb::FunctionData> ArrayDepthBind(
  duckdb::BindScalarFunctionInput& input) {
  const auto type = duckdb::ArrayType::ConvertDimensionsToList(
    input.GetArguments()[0]->GetReturnType());
  if (type.id() == duckdb::LogicalTypeId::LIST) {
    input.GetBoundFunction().GetArguments()[0] = type;
  }
  return std::make_unique<SimpleIntBindData>(CountListDepth(type));
}

struct ArrayLevels {
  struct Level {
    duckdb::VectorRows rows;
    const duckdb::list_entry_t* entries;
  };

  explicit ArrayLevels(const duckdb::Vector& array, int32_t ndims)
    : formats(ndims) {
    levels.reserve(ndims);
    const auto* vector = &array;
    for (int32_t d = 0; d < ndims; d++) {
      vector->ToUnifiedFormat(formats[d]);
      levels.push_back({duckdb::VectorRows{formats[d]},
                        formats[d].GetData<duckdb::list_entry_t>()});
      if (d + 1 < ndims) {
        vector = &duckdb::ListVector::GetChild(*vector);
      }
    }
  }

  template<typename Visit>
  bool Walk(duckdb::idx_t row, Visit&& visit) const {
    auto index = row;
    for (const auto& level : levels) {
      const auto mapped = level.rows.Index(index);
      if (!level.rows.Valid(mapped)) {
        return false;
      }
      const auto& entry = level.entries[mapped];
      if (entry.length == 0) {
        return false;
      }
      visit(entry.length);
      index = entry.offset;
    }
    return true;
  }

  std::vector<duckdb::UnifiedVectorFormat> formats;
  std::vector<Level> levels;
};

void ArrayNdimsFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                        duckdb::Vector& result) {
  auto& bind_data = irs::utils::downCast<SimpleIntBindData>(
    *irs::utils::downCast<duckdb::BoundFunctionExpression>(state.expr)
       .BindInfo());
  if (bind_data.ndims > 1) {
    const auto ndims = bind_data.ndims;
    const auto count = args.size();
    const ArrayLevels levels{args.data[0], ndims};
    result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
    auto* result_data = duckdb::FlatVector::GetDataMutable<int32_t>(result);
    auto& result_validity = duckdb::FlatVector::ValidityMutable(result);
    for (duckdb::idx_t i = 0; i < count; i++) {
      if (!levels.Walk(i, [](duckdb::idx_t) {})) {
        result_validity.SetInvalid(i);
        continue;
      }
      result_data[i] = ndims;
    }
    return;
  }
  duckdb::UnaryExecutor::Execute<duckdb::list_entry_t, int32_t>(
    args.data[0], result, args.size(),
    [&](duckdb::list_entry_t list) -> std::optional<int32_t> {
      // PG: empty array returns NULL
      if (list.length == 0) {
        return std::nullopt;
      }
      return bind_data.ndims;
    });
}

void ArrayDimsFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                       duckdb::Vector& result) {
  auto& bind_data = irs::utils::downCast<SimpleIntBindData>(
    *irs::utils::downCast<duckdb::BoundFunctionExpression>(state.expr)
       .BindInfo());
  auto ndims = bind_data.ndims;
  auto count = args.size();

  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  auto* result_data =
    duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result);
  auto& result_validity = duckdb::FlatVector::ValidityMutable(result);

  const ArrayLevels levels{args.data[0], ndims};
  for (duckdb::idx_t i = 0; i < count; i++) {
    std::string dims;
    if (!levels.Walk(i, [&](duckdb::idx_t length) {
          absl::StrAppend(&dims, "[1:", length, "]");
        })) {
      result_validity.SetInvalid(i);
      continue;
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
      irs::utils::downCast<duckdb::BoundFunctionExpression>(*dims));
  }
  if (dims->GetExpressionClass() == duckdb::ExpressionClass::BOUND_FUNCTION) {
    const auto& function =
      irs::utils::downCast<duckdb::BoundFunctionExpression>(*dims);
    if (function.Function().GetName().GetIdentifierName() == "list_value") {
      return std::max<size_t>(function.GetChildren().size(), 1);
    }
  }
  return 1;
}

std::unique_ptr<duckdb::FunctionData> ArrayFillBind(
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
  return std::make_unique<SimpleIntBindData>(static_cast<int32_t>(ndims));
}

struct IntegerList {
  duckdb::UnifiedVectorFormat lists;
  duckdb::UnifiedVectorFormat values;

  IntegerList(const duckdb::Vector& vector, duckdb::idx_t count) {
    vector.ToUnifiedFormat(lists);
    duckdb::ListVector::GetChild(vector).ToUnifiedFormat(values);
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
  out.reserve(entry.length);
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
  const auto ndims = static_cast<size_t>(
    irs::utils::downCast<SimpleIntBindData>(
      *irs::utils::downCast<duckdb::BoundFunctionExpression>(state.expr)
         .BindInfo())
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

std::unique_ptr<duckdb::FunctionData> ShuffleBind(
  duckdb::BindScalarFunctionInput& input) {
  auto type = input.GetArguments()[0]->GetReturnType();
  CheckPolymorphicType(type);
  if (type.id() == duckdb::LogicalTypeId::ARRAY) {
    type = duckdb::LogicalType::LIST(duckdb::ArrayType::GetChildType(type));
  }
  if (type.id() != duckdb::LogicalTypeId::LIST) {
    return nullptr;
  }
  auto& function = input.GetBoundFunction();
  function.GetArguments()[0] = type;
  function.SetReturnType(type);
  return nullptr;
}

[[noreturn]] IRS_NO_INLINE void ThrowTrimCount(uint64_t length) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_ARRAY_SUBSCRIPT_ERROR),
    ERR_MSG("number of elements to trim must be between 0 and ", length));
}

void TrimArrayFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                       duckdb::Vector& result) {
  duckdb::ListVector::GetChildMutable(result).Reference(
    duckdb::ListVector::GetChild(args.data[0]));
  duckdb::BinaryExecutor::Execute<duckdb::list_entry_t, int64_t,
                                  duckdb::list_entry_t>(
    args.data[0], args.data[1], result, args.size(),
    [](duckdb::list_entry_t array, int64_t count) {
      const auto trimmed = static_cast<uint64_t>(count);
      if (trimmed > array.length) [[unlikely]] {
        ThrowTrimCount(array.length);
      }
      array.length -= trimmed;
      return array;
    });
}

constexpr duckdb::idx_t kMaxSelectable =
  duckdb::idx_t{std::numeric_limits<duckdb::sel_t>::max()} + 1;
constexpr duckdb::idx_t kNoWindow = duckdb::idx_t{1} << 63;

void ShuffleFunction(duckdb::DataChunk& args, duckdb::ExpressionState& state,
                     duckdb::Vector& result) {
  auto& random = irs::utils::downCast<RandomState>(
                   *duckdb::ExecuteFunctionState::GetFunctionState(state))
                   .random;
  auto max_selectable = kMaxSelectable;
  SDB_IF_FAILURE("array_shuffle_limit_4") { max_selectable = 4; }
  const auto count = args.size();
  duckdb::UnifiedVectorFormat lists;
  args.data[0].ToUnifiedFormat(lists);
  std::optional<duckdb::VectorIterator<int32_t>> samples;
  if (args.ColumnCount() > 1) {
    samples.emplace(args.data[1]);
  }
  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  auto* entries =
    duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(result);
  auto& validity = duckdb::FlatVector::ValidityMutable(result);
  std::vector<duckdb::sel_t> indexes;
  auto base = kNoWindow;
  const auto flush = [&] {
    if (!indexes.empty()) {
      duckdb::ListVector::Append(
        result,
        duckdb::Vector{duckdb::ListVector::GetChild(args.data[0]), base,
                       duckdb::ListVector::GetListSize(args.data[0])},
        duckdb::SelectionVector{indexes.data(), indexes.size()},
        indexes.size());
      indexes.clear();
    }
  };
  auto offset = duckdb::ListVector::GetListSize(result);
  for (duckdb::idx_t row = 0; row < count; ++row) {
    const auto index = lists.sel->get_index(row);
    if (!lists.validity.RowIsValid(index) ||
        (samples && !(*samples)[row].IsValid())) {
      validity.SetInvalid(row);
      continue;
    }
    const auto entry = lists.GetData<duckdb::list_entry_t>()[index];
    if (entry.length > max_selectable) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                      ERR_MSG("array size exceeds the maximum allowed (",
                              kMaxSelectable, ")"));
    }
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
    if (absl::uint128{entry.offset - base} + entry.length > max_selectable) {
      flush();
      base = entry.offset;
    }
    const auto first = indexes.size();
    const auto begin = entry.offset - base;
    irs::containers::ReserveMore(indexes, entry.length);
    for (auto i = begin; i < begin + entry.length; ++i) {
      indexes.push_back(static_cast<duckdb::sel_t>(i));
    }
    const auto items = std::span{indexes}.subspan(first);
    for (duckdb::idx_t i = 0; i < picks; ++i) {
      const auto j =
        i +
        static_cast<duckdb::idx_t>(
          (absl::uint128{random.NextRandomInteger64()} * (entry.length - i)) >>
          64);
      std::swap(items[i], items[j]);
    }
    indexes.resize(first + picks);
    entries[row] = {offset, picks};
    offset += picks;
  }
  flush();
}

const duckdb::LogicalType* ElementOf(const duckdb::LogicalType& type) {
  switch (type.id()) {
    case duckdb::LogicalTypeId::LIST:
      return &duckdb::ListType::GetChildType(type);
    case duckdb::LogicalTypeId::ARRAY:
      return &duckdb::ArrayType::GetChildType(type);
    default:
      return nullptr;
  }
}

IRS_FORCE_INLINE char* Append(char* out, const duckdb::string_t& text) {
  duckdb::CopyStringWithSlack(duckdb::data_ptr_cast(out), text);
  return out + text.GetSize();
}

struct Delimiter {
  explicit Delimiter(const duckdb::string_t& delimiter)
    : text{delimiter}, size{delimiter.GetSize()} {
    std::memcpy(&word, text.GetData(), std::min<size_t>(size, sizeof(word)));
  }

  IRS_FORCE_INLINE char* After(char* out) const {
    if (size <= sizeof(word)) {
      std::memcpy(out, &word, sizeof(word));
      return out + size;
    }
    return Append(out, text);
  }

  const duckdb::string_t& text;
  size_t size;
  uint64_t word = 0;
};

IRS_FORCE_INLINE void StoreRow(duckdb::string_t& text,
                               duckdb::ArenaAllocator& arena, char* begin,
                               size_t room, size_t length) {
  arena.ShrinkHead(room - length);
  if (length > duckdb::string_t::INLINE_LENGTH) {
    std::construct_at(&text, begin, static_cast<uint32_t>(length));
  } else {
    text.SetInlined(begin, static_cast<uint32_t>(length));
  }
}

constexpr size_t kTooLarge = duckdb::string_t::MAX_STRING_SIZE + 1;
constexpr duckdb::idx_t kMaxWrapFreeLeaves =
  std::numeric_limits<size_t>::max() / (2 * kTooLarge);
constexpr size_t kMaxIntegerReservation = size_t{1} << 26;

struct ArrayToStringInput {
  explicit ArrayToStringInput(duckdb::DataChunk& args) {
    args.data[0].ToUnifiedFormat(lists);
    auto& values = duckdb::ListVector::GetChildMutable(args.data[0]);
    values.Flatten();
    values.ToUnifiedFormat(leaves);
    leaf_count = duckdb::ListVector::GetListSize(args.data[0]);
    nullable = !leaves.validity.CheckAllValid(leaf_count);
    recount_from =
      static_cast<size_t>(leaf_count <= kMaxWrapFreeLeaves) * kTooLarge;
  }

  duckdb::UnifiedVectorFormat lists;
  duckdb::UnifiedVectorFormat leaves;
  duckdb::idx_t leaf_count;
  bool nullable;
  size_t recount_from;
};

size_t TextLength(const duckdb::string_t& text) { return text.GetSize(); }

template<std::signed_integral T>
size_t TextLength(T value) {
  return duckdb::NumberText::Digits(duckdb::NumberText::Magnitude(value)) +
         (value < 0);
}

template<typename T, bool Nullable>
IRS_NO_INLINE absl::uint128 ExactRowSize(const T* values,
                                         duckdb::VectorRows leaves,
                                         duckdb::list_entry_t entry,
                                         const duckdb::string_t* null_string,
                                         size_t delimiter_size) {
  absl::uint128 size = 0;
  size_t parts = 0;
  for (auto i = entry.offset; i < entry.offset + entry.length; ++i) {
    if constexpr (Nullable) {
      if (!leaves.Valid(i)) {
        if (null_string) {
          size += null_string->GetSize();
          ++parts;
        }
        continue;
      }
    }
    size += TextLength(values[i]);
    ++parts;
  }
  if (parts > 1) {
    size += absl::uint128{parts - 1} * delimiter_size;
  }
  return size;
}

template<typename T, bool Nullable>
size_t CheckedRowSize(const T* values, duckdb::VectorRows leaves,
                      duckdb::list_entry_t entry,
                      const duckdb::string_t* null_string,
                      size_t delimiter_size) {
  const auto size = ExactRowSize<T, Nullable>(values, leaves, entry,
                                              null_string, delimiter_size);
  if (size > duckdb::string_t::MAX_STRING_SIZE) {
    duckdb::string_t::ThrowTooLarge(static_cast<size_t>(
      std::min<absl::uint128>(size, std::numeric_limits<size_t>::max())));
  }
  return static_cast<size_t>(size);
}

struct Run {
  duckdb::idx_t begin;
  duckdb::idx_t end;
  Delimiter delimiter;
  const duckdb::string_t* null_string;
};

template<typename Join>
void ForEachRun(duckdb::DataChunk& args, duckdb::Vector& result, Join&& join) {
  const auto count = args.size();
  duckdb::UnifiedVectorFormat delimiters;
  args.data[1].ToUnifiedFormat(delimiters);
  duckdb::UnifiedVectorFormat null_strings;
  if (args.ColumnCount() > 2) {
    args.data[2].ToUnifiedFormat(null_strings);
  }
  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  auto& validity = duckdb::FlatVector::ValidityMutable(result);
  const auto constant = [&](duckdb::idx_t i) {
    return args.data[i].GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR;
  };
  const auto step =
    constant(1) && (args.ColumnCount() == 2 || constant(2)) ? count : 1;
  for (duckdb::idx_t begin = 0; begin < count; begin += step) {
    const auto end = begin + step;
    const auto delimiter_row = delimiters.sel->get_index(begin);
    if (!delimiters.validity.RowIsValid(delimiter_row)) {
      for (auto row = begin; row < end; ++row) {
        validity.SetInvalid(row);
      }
      continue;
    }
    const duckdb::string_t* null_string = nullptr;
    if (null_strings.data) {
      const auto null_row = null_strings.sel->get_index(begin);
      if (null_strings.validity.RowIsValid(null_row)) {
        null_string = null_strings.GetData<duckdb::string_t>() + null_row;
      }
    }
    join(Run{begin, end,
             Delimiter{delimiters.GetData<duckdb::string_t>()[delimiter_row]},
             null_string});
  }
  if (args.AllConstant()) {
    result.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
  }
}

template<bool Nullable>
void JoinTextsExactly(const ArrayToStringInput& input, const Run& run,
                      duckdb::Vector& result);

template<bool Nullable, bool Exact = false>
IRS_FORCE_INLINE void JoinTexts(const ArrayToStringInput& input, const Run& run,
                                duckdb::Vector& result) {
  auto* texts = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result);
  auto& validity = duckdb::FlatVector::ValidityMutable(result);
  auto& arena = duckdb::StringVector::GetStringHeap(result).GetAllocator();
  const duckdb::VectorRows lists{input.lists};
  const auto* entries = input.lists.GetData<duckdb::list_entry_t>();
  const duckdb::VectorRows leaves{input.leaves};
  const auto* values = input.leaves.GetData<duckdb::string_t>();
  const auto valid = [&](duckdb::idx_t index) {
    if constexpr (Nullable) {
      return leaves.Valid(index);
    } else {
      return true;
    }
  };
  const duckdb::string_t* null_string = nullptr;
  if constexpr (Nullable) {
    null_string = run.null_string;
  }
  const auto delimiter = run.delimiter;
  const auto end = run.end;
  const auto recount_from = input.recount_from;
  for (auto row = run.begin; row < end; ++row) {
    const auto list = lists.Index(row);
    if (!lists.Valid(list)) {
      validity.SetInvalid(row);
      continue;
    }
    const auto entry = entries[list];
    size_t size = 0;
    size_t parts = 0;
    for (auto i = entry.offset; i < entry.offset + entry.length; ++i) {
      if (valid(i)) {
        size += values[i].GetSize();
      } else if (null_string) {
        size += null_string->GetSize();
      } else {
        continue;
      }
      ++parts;
    }
    if (parts == 0) {
      texts[row] = duckdb::string_t{0U};
      continue;
    }
    size += (parts - 1) * delimiter.size;
    if constexpr (Exact) {
      size = CheckedRowSize<duckdb::string_t, Nullable>(
        values, leaves, entry, null_string, delimiter.size);
    } else if (size >= recount_from) [[unlikely]] {
      return JoinTextsExactly<Nullable>(
        input, Run{row, end, run.delimiter, run.null_string}, result);
    }
    const auto room = size + delimiter.size + duckdb::STRING_COPY_SLACK;
    auto* begin = duckdb::char_ptr_cast(arena.Allocate(room));
    auto* out = begin;
    const auto* value = values + entry.offset;
    for (const auto* last = value + entry.length; value != last; ++value) {
      if (valid(value - values)) {
        out = Append(out, *value);
      } else if (null_string) {
        out = Append(out, *null_string);
      } else {
        continue;
      }
      out = delimiter.After(out);
    }
    StoreRow(texts[row], arena, begin, room, size);
  }
}

template<bool Nullable>
IRS_NO_INLINE void JoinTextsExactly(const ArrayToStringInput& input,
                                    const Run& run, duckdb::Vector& result) {
  JoinTexts<Nullable, true>(input, run, result);
}

void TextArrayToString(duckdb::DataChunk& args, duckdb::ExpressionState&,
                       duckdb::Vector& result) {
  const ArrayToStringInput input{args};
  ForEachRun(args, result, [&](const Run& run) {
    irs::Resolve(input.nullable, [&]<bool kNullable>() IRS_FORCE_INLINE {
      JoinTexts<kNullable>(input, run, result);
    });
  });
}

template<typename T, typename Writer, bool Nullable>
IRS_FORCE_INLINE void JoinIntegers(const ArrayToStringInput& input,
                                   const Run& run, duckdb::Vector& result) {
  static_assert(duckdb::NumberText::SLACK <= duckdb::STRING_COPY_SLACK);
  constexpr uint64_t kMaxSize =
    std::numeric_limits<T>::digits10 + 1 + !Writer::NON_NEGATIVE;
  auto* texts = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result);
  auto& validity = duckdb::FlatVector::ValidityMutable(result);
  auto& arena = duckdb::StringVector::GetStringHeap(result).GetAllocator();
  const duckdb::VectorRows lists{input.lists};
  const auto* entries = input.lists.GetData<duckdb::list_entry_t>();
  const duckdb::VectorRows leaves{input.leaves};
  const auto* values = input.leaves.GetData<T>();
  const auto valid = [&](const T* value) {
    if constexpr (Nullable) {
      return leaves.Valid(value - values);
    } else {
      return true;
    }
  };
  const duckdb::string_t* null_string = nullptr;
  if constexpr (Nullable) {
    null_string = run.null_string;
  }
  const auto null_size = null_string ? null_string->GetSize() : 0;
  const auto delimiter = run.delimiter;
  const auto end = run.end;
  const auto recount_from =
    std::min(input.recount_from, kMaxIntegerReservation);
  for (auto row = run.begin; row < end; ++row) {
    const auto list = lists.Index(row);
    if (!lists.Valid(list)) {
      validity.SetInvalid(row);
      continue;
    }
    const auto entry = entries[list];
    if (entry.length == 0) {
      texts[row] = duckdb::string_t{0U};
      continue;
    }
    auto size = entry.length * std::max(kMaxSize, null_size) +
                (entry.length - 1) * delimiter.size;
    if (size >= recount_from) [[unlikely]] {
      size = CheckedRowSize<T, Nullable>(values, leaves, entry, null_string,
                                         delimiter.size);
    }
    const auto room = size + delimiter.size + duckdb::STRING_COPY_SLACK;
    auto* begin = duckdb::char_ptr_cast(arena.Allocate(room));
    auto* out = begin;
    const auto* value = values + entry.offset;
    for (const auto* last = value + entry.length; value != last; ++value) {
      if (valid(value)) {
        out = Writer::WriteSigned(*value, out);
      } else if (null_string) {
        out = Append(out, *null_string);
      } else {
        continue;
      }
      out = delimiter.After(out);
    }
    StoreRow(
      texts[row], arena, begin, room,
      out == begin ? 0 : static_cast<size_t>(out - begin) - delimiter.size);
  }
}

template<std::signed_integral T>
void IntegerArrayToString(duckdb::DataChunk& args, duckdb::ExpressionState&,
                          duckdb::Vector& result) {
  const ArrayToStringInput input{args};
  const duckdb::VectorRows leaves{input.leaves};
  const auto* values = input.leaves.GetData<T>();
  T sample[duckdb::NumberText::SHAPE_SAMPLE] = {};
  duckdb::idx_t sampled = 0;
  for (duckdb::idx_t i = 0;
       i < input.leaf_count && sampled < duckdb::NumberText::SHAPE_SAMPLE;
       ++i) {
    if (leaves.Valid(i)) {
      sample[sampled++] = values[i];
    }
  }
  auto choice = duckdb::NumberText::ChooseIntegers<T>(
    sampled, [&](duckdb::idx_t i) { return sample[i]; });
  choice.non_negative =
    !input.nullable &&
    std::reduce(values, values + input.leaf_count, T{0}, std::bit_or{}) >= 0;
  ForEachRun(args, result, [&](const Run& run) {
    duckdb::NumberText::WithIntegers<T>(
      choice, [&](auto writer) IRS_FORCE_INLINE {
        using Writer = decltype(writer);
        if constexpr (Writer::NON_NEGATIVE) {
          JoinIntegers<T, Writer, false>(input, run, result);
        } else {
          irs::Resolve(input.nullable, [&]<bool kNullable>() IRS_FORCE_INLINE {
            JoinIntegers<T, Writer, kNullable>(input, run, result);
          });
        }
      });
  });
}

std::unique_ptr<duckdb::FunctionData> ArrayToStringBind(
  duckdb::BindScalarFunctionInput& input) {
  auto& array = input.GetArguments()[0];
  const auto* type = &array->GetReturnType();
  if (type->id() == duckdb::LogicalTypeId::UNKNOWN) {
    throw duckdb::ParameterNotResolvedException();
  }
  size_t depth = 0;
  while (const auto* element = ElementOf(*type)) {
    type = element;
    ++depth;
    if (type->IsNamed()) {
      break;
    }
  }
  auto& function = input.GetBoundFunction();
  duckdb::LogicalType values{duckdb::LogicalType::VARCHAR};
  if (!type->IsNamed()) {
    switch (type->id()) {
      case duckdb::LogicalTypeId::TINYINT:
      case duckdb::LogicalTypeId::SMALLINT:
      case duckdb::LogicalTypeId::INTEGER:
      case duckdb::LogicalTypeId::UTINYINT:
      case duckdb::LogicalTypeId::USMALLINT:
        values = duckdb::LogicalType::INTEGER;
        function.SetFunctionCallback(IntegerArrayToString<int32_t>);
        break;
      case duckdb::LogicalTypeId::BIGINT:
      case duckdb::LogicalTypeId::UINTEGER:
        values = duckdb::LogicalType::BIGINT;
        function.SetFunctionCallback(IntegerArrayToString<int64_t>);
        break;
      default:
        break;
    }
  }
  auto& context = input.GetClientContext();
  for (size_t level = 1; level < depth; ++level) {
    std::vector<std::unique_ptr<duckdb::Expression>> lists;
    lists.push_back(std::move(array));
    array = duckdb::FunctionBinder{context}.BindScalarFunction(
      "flatten", std::move(lists));
  }
  auto flat = duckdb::LogicalType::LIST(std::move(values));
  array =
    duckdb::BoundCastExpression::AddCastToType(context, std::move(array), flat);
  function.GetArguments()[0] = std::move(flat);
  return nullptr;
}

}  // namespace

void RegisterPgArrayFunctions(duckdb::BuiltinFunctions& loader) {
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
  loader.AddFunction(array_ndims);

  duckdb::ScalarFunction array_dims{
    "array_dims",
    {
      list_any,
    },
    duckdb::LogicalType::VARCHAR,
    ArrayDimsFunction,
    ArrayDepthBind,
  };
  loader.AddFunction(array_dims);

  {
    const auto int_list =
      duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
    duckdb::ScalarFunctionSet set{"array_fill"};
    for (const auto& arguments :
         {std::vector<duckdb::LogicalType>{duckdb::LogicalType::ANY, int_list},
          std::vector<duckdb::LogicalType>{duckdb::LogicalType::ANY, int_list,
                                           int_list}}) {
      duckdb::ScalarFunction function{set.name, arguments, list_any,
                                      ArrayFillFunction, ArrayFillBind};
      function.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
      set.AddFunction(std::move(function));
    }
    set.SetFallible();
    loader.AddFunction(set);
  }

  {
    duckdb::ScalarFunctionSet set{"array_to_string"};
    for (const auto& arguments : {std::vector<duckdb::LogicalType>{
                                    list_any, duckdb::LogicalType::VARCHAR},
                                  std::vector<duckdb::LogicalType>{
                                    list_any, duckdb::LogicalType::VARCHAR,
                                    duckdb::LogicalType::VARCHAR}}) {
      duckdb::ScalarFunction function{set.name, arguments,
                                      duckdb::LogicalType::VARCHAR,
                                      TextArrayToString, ArrayToStringBind};
      function.SetNullHandling(duckdb::FunctionNullHandling::SPECIAL_HANDLING);
      set.AddFunction(std::move(function));
    }
    loader.AddFunction(set);
  }

  {
    const auto array =
      duckdb::LogicalType::LIST(duckdb::LogicalType::TEMPLATE("T"));
    duckdb::ScalarFunction function{"trim_array",
                                    {array, duckdb::LogicalType::BIGINT},
                                    array,
                                    TrimArrayFunction};
    function.SetFallible();
    loader.AddFunction(std::move(function));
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
    loader.AddFunction(std::move(function));
  }
}

}  // namespace sdb::connector
