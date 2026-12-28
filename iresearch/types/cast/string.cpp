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

#include <absl/strings/str_cat.h>

#include <utility>
#include <vector>

#include "iresearch/types/bignum.hpp"
#include "iresearch/types/cast/bound_data.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/types/operator/coarsen_timestamp.hpp"
#include "iresearch/types/text/parse.hpp"
#include "iresearch/utils/error/conversion_exception.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/struct.hpp"

namespace duckdb {

template<typename T>
static bool StringEnumCastLoop(const VectorIterator<string_t>& source_data,
                               VectorScatterWriter<T>& result_data,
                               const LogicalType& result_type, idx_t count,
                               VectorTryCastData& vector_cast_data) {
  for (idx_t i = 0; i < count; i++) {
    auto source_entry = source_data[i];
    if (!source_entry.IsValid()) {
      result_data.SetInvalid(i);
      continue;
    }
    auto& source_val = source_entry.GetValue();
    auto pos = EnumType::GetPos(result_type, source_val);
    if (pos == -1) {
      result_data[i] = HandleVectorCastError::Operation<T>(
        HandleVectorCastError::NeedsMessage(vector_cast_data)
          ? CastExceptionText<string_t>(source_val, result_type)
          : std::string(),
        result_data, i, vector_cast_data);
    } else {
      result_data[i] = UnsafeNumericCast<T>(pos);
    }
  }
  return vector_cast_data.all_converted;
}

template<typename T>
static bool StringEnumCast(Vector& source, Vector& result, idx_t count,
                           CastParameters& parameters) {
  auto result_vector_type =
    source.GetVectorType() == VectorType::CONSTANT_VECTOR
      ? VectorType::CONSTANT_VECTOR
      : VectorType::FLAT_VECTOR;

  auto source_data = source.Values<string_t>();
  auto result_data = FlatVector::ScatterWriter<T>(result);

  VectorTryCastData vector_cast_data(result, parameters);
  auto cast_result = StringEnumCastLoop(
    source_data, result_data, result.GetType(), count, vector_cast_data);
  result.SetVectorType(result_vector_type);
  return cast_result;
}

template<typename FORM>
struct VectorTextParseOperator {
  template<typename INPUT_TYPE, typename RESULT_TYPE>
  static RESULT_TYPE Operation(const INPUT_TYPE& input, ValidityMask& mask,
                               idx_t idx, VectorTryCastData& data) {
    RESULT_TYPE output;
    if (TextParse::Number<FORM>(input.GetData(), input.GetSize(),
                                TextParse::Limit(input), '.', output)
          .Ok()) [[likely]] {
      return output;
    }
    return HandleVectorCastError::Operation<RESULT_TYPE>(
      HandleVectorCastError::NeedsMessage(data)
        ? CastExceptionText<INPUT_TYPE, RESULT_TYPE>(input)
        : std::string(),
      mask, idx, data);
  }
};

template<typename T>
static bool StringParseCast(Vector& source, Vector& result, idx_t count,
                            CastParameters& parameters) {
  return TextParse::WithDuckDBForm(parameters.strict, [&](auto form) {
    return VectorCastHelpers::TemplatedTryCastLoop<
      string_t, T, VectorTextParseOperator<decltype(form)>>(source, result,
                                                            count, parameters);
  });
}

static BoundCastInfo VectorStringCastNumericSwitch(BindCastInput& input,
                                                   const LogicalType& source,
                                                   const LogicalType& target) {
  // now switch on the result type
  switch (target.id()) {
    case LogicalTypeId::ENUM: {
      switch (target.InternalType()) {
        case PhysicalType::UINT8:
          return StringEnumCast<uint8_t>;
        case PhysicalType::UINT16:
          return StringEnumCast<uint16_t>;
        case PhysicalType::UINT32:
          return StringEnumCast<uint32_t>;
        default:
          throw InternalException(
            "ENUM can only have unsigned integers (except UINT64) as physical "
            "types");
      }
    }
    case LogicalTypeId::BOOLEAN:
      return BoundCastInfo(
        &VectorCastHelpers::TryCastStrictLoop<string_t, bool, duckdb::TryCast>);
    case LogicalTypeId::TINYINT:
      return BoundCastInfo(&StringParseCast<int8_t>);
    case LogicalTypeId::SMALLINT:
      return BoundCastInfo(&StringParseCast<int16_t>);
    case LogicalTypeId::INTEGER:
      return BoundCastInfo(&StringParseCast<int32_t>);
    case LogicalTypeId::BIGINT:
      return BoundCastInfo(&StringParseCast<int64_t>);
    case LogicalTypeId::UTINYINT:
      return BoundCastInfo(&StringParseCast<uint8_t>);
    case LogicalTypeId::USMALLINT:
      return BoundCastInfo(&StringParseCast<uint16_t>);
    case LogicalTypeId::UINTEGER:
      return BoundCastInfo(&StringParseCast<uint32_t>);
    case LogicalTypeId::UBIGINT:
      return BoundCastInfo(&StringParseCast<uint64_t>);
    case LogicalTypeId::HUGEINT:
      return BoundCastInfo(&StringParseCast<hugeint_t>);
    case LogicalTypeId::UHUGEINT:
      return BoundCastInfo(&StringParseCast<uhugeint_t>);
    case LogicalTypeId::FLOAT:
      return BoundCastInfo(&StringParseCast<float>);
    case LogicalTypeId::DOUBLE:
      return BoundCastInfo(&StringParseCast<double>);
    case LogicalTypeId::INTERVAL:
      return BoundCastInfo(
        &VectorCastHelpers::TryCastErrorLoop<string_t, interval_t,
                                             duckdb::TryCastErrorMessage>);
    case LogicalTypeId::DECIMAL:
      return BoundCastInfo(&VectorCastHelpers::ToDecimalCast<string_t>);
    default:
      return DefaultCasts::TryVectorNullCast;
  }
}

//===--------------------------------------------------------------------===//
// string -> list casting
//===--------------------------------------------------------------------===//
struct StringToListBoundCastData : public ListBoundCastData {
  StringToListBoundCastData(BoundCastInfo child_cast, char array_delimiter)
    : ListBoundCastData(std::move(child_cast)),
      array_delimiter(array_delimiter) {}

  char array_delimiter;

 public:
  std::unique_ptr<BoundCastData> Copy() const override {
    return std::make_unique<StringToListBoundCastData>(child_cast_info.Copy(),
                                                       array_delimiter);
  }
};

static constexpr idx_t PARTS_PER_ROW = 4;

static constexpr auto ALL_PARTS_PRESENT = [](idx_t) { return true; };

template<typename PARTS_OF, typename IS_PRESENT = decltype(ALL_PARTS_PRESENT)>
static bool CastParts(const BoundCastInfo& cast,
                      optional_ptr<FunctionLocalState> local_state,
                      Vector& texts, Vector& values, idx_t total,
                      Vector& result, idx_t count, bool fails_row,
                      CastParameters& parameters, PARTS_OF&& parts_of,
                      const IS_PRESENT& is_present = ALL_PARTS_PRESENT) {
  CastParameters part_parameters(parameters, cast.GetCastData(), local_state);
  if (VectorCastHelpers::CastPresentRows(cast, texts, values, total,
                                         part_parameters, is_present)) {
    return true;
  }
  if (!fails_row) {
    return false;
  }
  const auto text_validity = texts.Validity();
  const auto value_validity = values.Validity();
  const auto& rows = FlatVector::Validity(result);
  for (idx_t row = 0; row < count; row++) {
    if (!rows.RowIsValid(row)) {
      continue;
    }
    const list_entry_t parts = parts_of(row);
    for (auto part = parts.offset; part < parts.offset + parts.length; part++) {
      if (text_validity.IsValid(part) && !value_validity.IsValid(part)) {
        FlatVector::SetNull(result, row, true);
        break;
      }
    }
  }
  return false;
}

template<bool CUSTOM_DELIMITER>
static bool SplitListParts(const string_t& input, idx_t& child_end,
                           Vector& child, const CastParameters& parameters) {
  if (CUSTOM_DELIMITER) {
    return VectorStringToList::SplitStringList(
      input,
      downCast<StringToListBoundCastData>(*parameters.cast_data)
        .array_delimiter,
      child_end, child, parameters);
  }
  return VectorStringToList::SplitStringList(input, child_end, child,
                                             parameters);
}

template<bool CUSTOM_DELIMITER>
static bool StringToListCastLoop(const Vector& source,
                                 const string_t* source_data,
                                 ValidityMask& source_mask, Vector& result,
                                 ValidityMask& result_mask, idx_t count,
                                 CastParameters& parameters,
                                 const SelectionVector* sel) {
  Vector varchar_vector(LogicalType::VARCHAR, PARTS_PER_ROW * count);
  StringVector::AddHeapReference(varchar_vector, source);

  auto list_data = FlatVector::GetDataMutable<list_entry_t>(result);

  VectorTryCastData vector_cast_data(result, parameters);
  idx_t total = 0;
  for (idx_t i = 0; i < count; i++) {
    idx_t idx = i;
    if (sel) {
      idx = sel->get_index(i);
    }
    if (!source_mask.RowIsValid(idx)) {
      result_mask.SetInvalid(i);
      continue;
    }

    list_data[i].offset = total;
    if (!SplitListParts<CUSTOM_DELIMITER>(source_data[idx], total,
                                          varchar_vector, parameters)) {
      auto error =
        HandleVectorCastError::NeedsMessage(vector_cast_data)
          ? absl::StrCat("Type VARCHAR with value '", source_data[idx].AsView(),
                         "' can't be cast to the destination type ",
                         result.GetType().ToString())
          : std::string();
      HandleVectorCastError::Operation<string_t>(error, result_mask, i,
                                                 vector_cast_data);
    }
    list_data[i].length =
      total -
      list_data[i]
        .offset;  // length is the amount of parts coming from this string
  }

  ListVector::Reserve(result, total);
  auto& result_child = ListVector::GetChildMutable(result);
  auto& cast_data = downCast<ListBoundCastData>(*parameters.cast_data);
  const bool parts_converted =
    CastParts(cast_data.child_cast_info, parameters.local_state, varchar_vector,
              result_child, total, result, count, parameters.nullify_parent,
              parameters, [&](idx_t row) { return list_data[row]; });
  // set the list size after the child cast, since the cast may have replaced
  // the child buffer
  ListVector::SetListSize(result, total);
  return parts_converted && vector_cast_data.all_converted;
}

bool VectorStringToList::StringToNestedTypeCastLoop(
  const Vector& source, const string_t* source_data, ValidityMask& source_mask,
  Vector& result, ValidityMask& result_mask, idx_t count,
  CastParameters& parameters, const SelectionVector* sel) {
  return StringToListCastLoop<false>(source, source_data, source_mask, result,
                                     result_mask, count, parameters, sel);
}

struct VectorStringToDelimitedList {
  static bool StringToNestedTypeCastLoop(
    const Vector& source, const string_t* source_data,
    ValidityMask& source_mask, Vector& result, ValidityMask& result_mask,
    idx_t count, CastParameters& parameters, const SelectionVector* sel) {
    return StringToListCastLoop<true>(source, source_data, source_mask, result,
                                      result_mask, count, parameters, sel);
  }
};

static LogicalType InitVarcharStructType(const LogicalType& target) {
  child_list_t<LogicalType> child_types;
  for (auto& child : StructType::GetChildTypes(target)) {
    child_types.push_back(std::make_pair(child.first, LogicalType::VARCHAR));
  }

  return LogicalType::STRUCT(child_types);
}

//===--------------------------------------------------------------------===//
// string -> struct casting
//===--------------------------------------------------------------------===//
bool VectorStringToStruct::StringToNestedTypeCastLoop(
  const Vector& source, const string_t* source_data, ValidityMask& source_mask,
  Vector& result, ValidityMask& result_mask, idx_t count,
  CastParameters& parameters, const SelectionVector* sel) {
  auto varchar_struct_type = InitVarcharStructType(result.GetType());
  Vector varchar_vector(varchar_struct_type, count);
  auto& child_vectors = StructVector::GetEntries(varchar_vector);
  for (auto& child : child_vectors) {
    StringVector::AddHeapReference(child, source);
  }
  auto& result_children = StructVector::GetEntries(result);
  auto is_unnamed = result.GetType().id() == LogicalTypeId::TUPLE;

  string_map_t<idx_t> child_names;
  Vector key_strings(LogicalType::VARCHAR);
  std::vector<std::reference_wrapper<ValidityMask>> child_masks;
  for (idx_t child_idx = 0; child_idx < result_children.size(); child_idx++) {
    if (!is_unnamed) {
      child_names.insert({StructType::GetChildName(result.GetType(), child_idx)
                            .GetIdentifierName(),
                          child_idx});
    }
    child_masks.emplace_back(
      FlatVector::ValidityMutable(child_vectors[child_idx]));
    child_masks[child_idx].get().SetAllInvalid(count);
  }

  VectorTryCastData vector_cast_data(result, parameters);
  for (idx_t i = 0; i < count; i++) {
    idx_t idx = i;
    if (sel) {
      idx = sel->get_index(i);
    }
    if (!source_mask.RowIsValid(idx)) {
      result_mask.SetInvalid(i);
      continue;
    }
    if (!VectorStringToStruct::SplitStruct(source_data[idx], child_vectors, i,
                                           child_names, key_strings,
                                           child_masks)) {
      auto error =
        HandleVectorCastError::NeedsMessage(vector_cast_data)
          ? absl::StrCat("Type VARCHAR with value '", source_data[idx].AsView(),
                         "' can't be cast to the destination type ",
                         result.GetType().ToString())
          : std::string();
      for (auto& child_mask : child_masks) {
        child_mask.get().SetInvalid(
          i);  // some values may have already been found and set valid
      }
      HandleVectorCastError::Operation<string_t>(error, result_mask, i,
                                                 vector_cast_data);
    }
  }

  auto& cast_data = downCast<StructBoundCastData>(*parameters.cast_data);
  auto& lstate = downCast<StructCastLocalState>(*parameters.local_state);
  D_ASSERT(cast_data.child_cast_info.size() == result_children.size());

  for (idx_t child_idx = 0; child_idx < result_children.size(); child_idx++) {
    if (!CastParts(cast_data.child_cast_info[child_idx],
                   lstate.local_states[child_idx], child_vectors[child_idx],
                   result_children[child_idx], count, result, count,
                   parameters.nullify_parent, parameters,
                   [](idx_t row) { return list_entry_t{row, 1}; },
                   [&](idx_t row) { return result_mask.RowIsValid(row); })) {
      vector_cast_data.all_converted = false;
    }
  }
  return vector_cast_data.all_converted;
}

//===--------------------------------------------------------------------===//
// string -> map casting
//===--------------------------------------------------------------------===//
static std::unique_ptr<FunctionLocalState> InitMapCastLocalState(
  CastLocalStateParameters& parameters) {
  auto& cast_data = downCast<MapBoundCastData>(*parameters.cast_data);
  auto result = std::make_unique<MapCastLocalState>();

  if (cast_data.key_cast.HasInitLocalState()) {
    CastLocalStateParameters child_params(parameters,
                                          cast_data.key_cast.GetCastData());
    result->key_state = cast_data.key_cast.InitLocalState(child_params);
  }
  if (cast_data.value_cast.HasInitLocalState()) {
    CastLocalStateParameters child_params(parameters,
                                          cast_data.value_cast.GetCastData());
    result->value_state = cast_data.value_cast.InitLocalState(child_params);
  }
  return std::move(result);
}

bool VectorStringToMap::StringToNestedTypeCastLoop(
  const Vector& source, const string_t* source_data, ValidityMask& source_mask,
  Vector& result, ValidityMask& result_mask, idx_t count,
  CastParameters& parameters, const SelectionVector* sel) {
  Vector varchar_key_vector(LogicalType::VARCHAR, PARTS_PER_ROW * count);
  Vector varchar_val_vector(LogicalType::VARCHAR, PARTS_PER_ROW * count);
  StringVector::AddHeapReference(varchar_key_vector, source);
  StringVector::AddHeapReference(varchar_val_vector, source);
  auto list_data = FlatVector::GetDataMutable<list_entry_t>(result);

  VectorTryCastData vector_cast_data(result, parameters);
  idx_t total = 0;
  for (idx_t i = 0; i < count; i++) {
    idx_t idx = i;
    if (sel) {
      idx = sel->get_index(i);
    }
    if (!source_mask.RowIsValid(idx)) {
      result_mask.SetInvalid(i);
      continue;
    }

    list_data[i].offset = total;
    if (!VectorStringToMap::SplitStringMap(source_data[idx], total,
                                           varchar_key_vector,
                                           varchar_val_vector, parameters)) {
      auto error =
        HandleVectorCastError::NeedsMessage(vector_cast_data)
          ? absl::StrCat("Type VARCHAR with value '", source_data[idx].AsView(),
                         "' can't be cast to the destination type ",
                         result.GetType().ToString())
          : std::string();
      FlatVector::SetNull(result, i, true);
      HandleVectorCastError::Operation<string_t>(error, result_mask, i,
                                                 vector_cast_data);
    }
    list_data[i].length = total - list_data[i].offset;
  }

  ListVector::Reserve(result, total);
  auto& result_key_child = MapVector::GetKeys(result);
  auto& result_val_child = MapVector::GetValues(result);
  auto& cast_data = downCast<MapBoundCastData>(*parameters.cast_data);
  auto& lstate = downCast<MapCastLocalState>(*parameters.local_state);

  const auto entries_of = [&](idx_t row) { return list_data[row]; };
  const bool keys_converted = CastParts(
    cast_data.key_cast, lstate.key_state, varchar_key_vector, result_key_child,
    total, result, count, true, parameters, entries_of);
  const bool values_converted =
    CastParts(cast_data.value_cast, lstate.value_state, varchar_val_vector,
              result_val_child, total, result, count, parameters.nullify_parent,
              parameters, entries_of);
  // set the list size after the child casts, since the casts may have replaced
  // the child buffers
  ListVector::SetListSize(result, total);

  vector_cast_data.all_converted &= keys_converted && values_converted;
  if (!parameters.error_message) {
    MapVector::MapConversionVerify(result, count);
    return vector_cast_data.all_converted;
  }
  MapValidityChecker checker(result, result_key_child);
  for (idx_t row_idx = 0; row_idx < count; row_idx++) {
    if (!result_mask.RowIsValid(row_idx)) {
      continue;
    }
    const auto reason = checker.CheckRow(row_idx);
    if (reason != MapInvalidReason::VALID) {
      HandleVectorCastError::Operation<string_t>(
        reason == MapInvalidReason::NULL_KEY ? "Map keys can not be NULL."
                                             : "Map keys must be unique.",
        result_mask, row_idx, vector_cast_data);
    }
  }
  return vector_cast_data.all_converted;
}

//===--------------------------------------------------------------------===//
// string -> array casting
//===--------------------------------------------------------------------===//
bool VectorStringToArray::StringToNestedTypeCastLoop(
  const Vector& source, const string_t* source_data, ValidityMask& source_mask,
  Vector& result, ValidityMask& result_mask, idx_t count,
  CastParameters& parameters, const SelectionVector* sel) {
  const idx_t array_size = ArrayType::GetSize(result.GetType());
  bool all_lengths_match = true;

  const auto child_count = array_size * count;
  Vector varchar_vector(LogicalType::VARCHAR, child_count);
  StringVector::AddHeapReference(varchar_vector, source);

  VectorTryCastData vector_cast_data(result, parameters);
  for (idx_t i = 0; i < count; i++) {
    idx_t idx = i;
    if (sel) {
      idx = sel->get_index(i);
    }
    const idx_t child_begin = i * array_size;
    idx_t elements = 0;
    bool split = true;
    if (source_mask.RowIsValid(idx)) {
      split = VectorStringToArray::SplitStringArray(
        source_data[idx], child_begin, array_size, elements, varchar_vector,
        parameters);
      if (elements != array_size && all_lengths_match) {
        all_lengths_match = false;
        auto msg = absl::StrCat(
          "Type VARCHAR with value '", source_data[idx].AsView(),
          "' can't be cast to the destination type ",
          result.GetType().ToString(),
          ", the size of the array must match the destination type");
        if (parameters.strict) {
          throw ConversionException(msg);
        }
        HandleCastError::AssignError(msg, parameters);
      }
    }
    if (elements != array_size || !source_mask.RowIsValid(idx)) {
      result_mask.SetInvalid(i);
      for (idx_t j = 0; j < array_size; j++) {
        FlatVector::SetNull(varchar_vector, child_begin + j, true);
      }
    } else if (!split) {
      auto error =
        HandleVectorCastError::NeedsMessage(vector_cast_data)
          ? absl::StrCat("Type VARCHAR with value '", source_data[idx].AsView(),
                         "' can't be cast to the destination type ",
                         result.GetType().ToString())
          : std::string();
      HandleVectorCastError::Operation<string_t>(error, result_mask, i,
                                                 vector_cast_data);
    }
  }

  auto& cast_data = downCast<ArrayBoundCastData>(*parameters.cast_data);
  auto& result_child = ArrayVector::GetChildMutable(result);
  const bool parts_converted = CastParts(
    cast_data.child_cast_info, parameters.local_state, varchar_vector,
    result_child, child_count, result, count, parameters.nullify_parent,
    parameters,
    [&](idx_t row) { return list_entry_t{row * array_size, array_size}; },
    [&](idx_t part) { return result_mask.RowIsValid(part / array_size); });
  result_child.Flatten();

  return all_lengths_match && parts_converted && vector_cast_data.all_converted;
}

template<typename T>
static bool StringToNestedTypeCast(Vector& source, Vector& result, idx_t count,
                                   CastParameters& parameters) {
  D_ASSERT(source.GetType().id() == LogicalTypeId::VARCHAR);

  switch (source.GetVectorType()) {
    case VectorType::CONSTANT_VECTOR: {
      auto source_data = ConstantVector::GetData<string_t>(source);
      auto& source_mask = ConstantVector::Validity(source);
      auto& result_mask = FlatVector::ValidityMutable(result);
      auto ret =
        T::StringToNestedTypeCastLoop(source, source_data, source_mask, result,
                                      result_mask, 1, parameters, nullptr);
      // a child may be neither flat nor constant - a VARIANT child is shredded
      // - and setting the type directly would propagate into a buffer that
      // cannot represent it
      result.FlattenAndSetConstant();
      return ret;
    }
    default: {
      UnifiedVectorFormat unified_source;

      source.ToUnifiedFormat(unified_source);
      auto source_sel = unified_source.sel;
      auto source_data = UnifiedVectorFormat::GetData<string_t>(unified_source);
      auto& source_mask = unified_source.validity;
      auto& result_mask = FlatVector::ValidityMutable(result);

      return T::StringToNestedTypeCastLoop(source, source_data, source_mask,
                                           result, result_mask, count,
                                           parameters, source_sel);
    }
  }
}

BoundCastInfo DefaultCasts::StringToListCast(BindCastInput& input,
                                             const LogicalType& target,
                                             char array_delimiter) {
  auto child_cast =
    input.GetCastFunction(LogicalType::VARCHAR, ListType::GetChildType(target));
  if (child_cast.UsesFunction(
        &StringToNestedTypeCast<VectorStringToDelimitedList>)) {
    array_delimiter =
      downCast<StringToListBoundCastData>(*child_cast.GetCastData())
        .array_delimiter;
  }
  if (array_delimiter == ',') {
    return BoundCastInfo(
      &StringToNestedTypeCast<VectorStringToList>,
      std::make_unique<ListBoundCastData>(std::move(child_cast)),
      ListBoundCastData::InitListLocalState);
  }
  return BoundCastInfo(&StringToNestedTypeCast<VectorStringToDelimitedList>,
                       std::make_unique<StringToListBoundCastData>(
                         std::move(child_cast), array_delimiter),
                       ListBoundCastData::InitListLocalState);
}

struct TryCastTimestampText {
  template<typename SRC, typename DST>
  static bool Operation(SRC input, DST& result, CastParameters& parameters) {
    if (duckdb::TryCast::Operation(input, result, parameters.strict))
      [[likely]] {
      return true;
    }
    timestamp_t micros;
    if (duckdb::TryCastErrorMessage::Operation(input, micros, parameters)) {
      HandleCastError::AssignError(
        CoarsenTimestamp::kOutOfRange, parameters,
        HandleCastError::DATETIME_VALUE_OUT_OF_RANGE);
    }
    return false;
  }
};

BoundCastInfo DefaultCasts::StringCastSwitch(BindCastInput& input,
                                             const LogicalType& source,
                                             const LogicalType& target) {
  switch (target.id()) {
    case LogicalTypeId::DATE:
      return BoundCastInfo(
        &VectorCastHelpers::TryCastErrorLoop<string_t, date_t,
                                             duckdb::TryCastErrorMessage>);
    case LogicalTypeId::TIME:
      return BoundCastInfo(
        &VectorCastHelpers::TryCastErrorLoop<string_t, dtime_t,
                                             duckdb::TryCastErrorMessage>);
    case LogicalTypeId::TIME_NS:
      return BoundCastInfo(
        &VectorCastHelpers::TryCastErrorLoop<string_t, dtime_ns_t,
                                             duckdb::TryCastErrorMessage>);
    case LogicalTypeId::TIME_TZ:
      return BoundCastInfo(
        &VectorCastHelpers::TryCastErrorLoop<string_t, dtime_tz_t,
                                             duckdb::TryCastErrorMessage>);
    case LogicalTypeId::TIMESTAMP:
      return BoundCastInfo(
        &VectorCastHelpers::TryCastErrorLoop<string_t, timestamp_t,
                                             duckdb::TryCastErrorMessage>);
    case LogicalTypeId::TIMESTAMP_TZ:
      return BoundCastInfo(
        &VectorCastHelpers::TryCastErrorLoop<string_t, timestamp_tz_t,
                                             duckdb::TryCastErrorMessage>);
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return BoundCastInfo(
        &VectorCastHelpers::TryCastErrorLoop<string_t, timestamp_tz_ns_t,
                                             duckdb::TryCastErrorMessage>);
    case LogicalTypeId::TIMESTAMP_NS:
      return BoundCastInfo(
        &VectorCastHelpers::TryCastErrorLoop<string_t, timestamp_ns_t,
                                             TryCastTimestampText>);
    case LogicalTypeId::TIMESTAMP_SEC:
      return BoundCastInfo(
        &VectorCastHelpers::TryCastErrorLoop<string_t, timestamp_sec_t,
                                             TryCastTimestampText>);
    case LogicalTypeId::TIMESTAMP_MS:
      return BoundCastInfo(
        &VectorCastHelpers::TryCastErrorLoop<string_t, timestamp_ms_t,
                                             TryCastTimestampText>);
    case LogicalTypeId::BLOB:
      return BoundCastInfo(
        &VectorCastHelpers::TryCastStringLoop<string_t, string_t,
                                              duckdb::TryCastToBlob>);
    case LogicalTypeId::BIT:
      return BoundCastInfo(
        &VectorCastHelpers::TryCastStringLoop<string_t, string_t,
                                              duckdb::TryCastToBit>);
    case LogicalTypeId::UUID:
      return BoundCastInfo(
        &VectorCastHelpers::TryCastStringLoop<string_t, hugeint_t,
                                              duckdb::TryCastToUUID>);
    case LogicalTypeId::GEOMETRY:
      return BoundCastInfo(
        &VectorCastHelpers::TryCastStringLoop<string_t, string_t,
                                              duckdb::TryCastToGeometry>);
    case LogicalTypeId::SQLNULL:
      return &DefaultCasts::TryVectorNullCast;
    case LogicalTypeId::VARCHAR:
      return &DefaultCasts::ReinterpretCast;
    case LogicalTypeId::LIST:
      return StringToListCast(
        input, target,
        ListType::GetChildType(target).id() == LogicalTypeId::GEOMETRY ? ':'
                                                                       : ',');
    case LogicalTypeId::ARRAY:
      // the second argument allows for a secondary casting function to be
      // passed in the CastParameters
      return BoundCastInfo(
        &StringToNestedTypeCast<VectorStringToArray>,
        ArrayBoundCastData::BindArrayToArrayCast(
          input, LogicalType::ARRAY(LogicalType::VARCHAR, optional_idx()),
          target),
        ArrayBoundCastData::InitArrayLocalState);
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::TUPLE:
      return BoundCastInfo(&StringToNestedTypeCast<VectorStringToStruct>,
                           StructBoundCastData::BindStructToStructCast(
                             input, InitVarcharStructType(target), target),
                           StructBoundCastData::InitStructCastLocalState);
    case LogicalTypeId::MAP:
      return BoundCastInfo(
        &StringToNestedTypeCast<VectorStringToMap>,
        MapBoundCastData::BindMapToMapCast(
          input, LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR),
          target),
        InitMapCastLocalState);
    case LogicalTypeId::BIGNUM:
      return BoundCastInfo(
        &VectorCastHelpers::TryCastStringLoop<string_t, bignum_t,
                                              TryCastToBignum>);
    default:
      return VectorStringCastNumericSwitch(input, source, target);
  }
}

}  // namespace duckdb
