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
#include "iresearch/types/bit.hpp"
#include "iresearch/types/blob.hpp"
#include "iresearch/types/cast/bound_data.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/types/geometry.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/logical_type_axis.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/text/parse.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/error/errcodes.hpp"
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
        result_data, i, vector_cast_data, ERRCODE_INVALID_TEXT_REPRESENTATION);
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
    const auto parsed = TextParse::Number<FORM>(
      input.GetData(), input.GetSize(), TextParse::Limit(input), '.', output);
    if (parsed.Ok()) [[likely]] {
      return output;
    }
    return HandleVectorCastError::Operation<RESULT_TYPE>(
      HandleVectorCastError::NeedsMessage(data)
        ? CastExceptionText<INPUT_TYPE, RESULT_TYPE>(input)
        : std::string(),
      mask, idx, data,
      parsed.OutOfRange() ? ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE
                          : ERRCODE_INVALID_TEXT_REPRESENTATION);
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

static constexpr idx_t PARTS_PER_ROW = 4;

template<typename PARTS_OF>
static bool CastParts(const BoundCastInfo& cast,
                      optional_ptr<FunctionLocalState> local_state,
                      Vector& texts, Vector& values, idx_t total,
                      Vector& result, idx_t count, bool fails_row,
                      CastParameters& parameters, PARTS_OF&& parts_of) {
  CastParameters part_parameters(parameters, cast.GetCastData(), local_state);
  if (cast.Cast(texts, values, total, part_parameters)) {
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

template<typename SPLIT>
static bool SplitTexts(const Vector& source, Vector& result, idx_t count,
                       CastParameters& parameters, SPLIT&& split) {
  const auto texts = source.Values<string_t>();
  auto& validity = FlatVector::ValidityMutable(result);
  VectorTryCastData cast_data(result, parameters);
  for (idx_t row = 0; row < count; row++) {
    const auto text = texts[row];
    if (!text.IsValid()) {
      validity.SetInvalid(row);
    } else if (!split(row, text.GetValue())) [[unlikely]] {
      HandleVectorCastError::Operation<string_t>(
        HandleVectorCastError::NeedsMessage(cast_data)
          ? MalformedNestedText(text.GetValue(), result.GetType())
          : std::string(),
        validity, row, cast_data, ERRCODE_INVALID_TEXT_REPRESENTATION);
    }
  }
  return cast_data.all_converted;
}

template<typename SPLIT>
static bool SplitTextsIntoLists(const Vector& source, Vector& result,
                                idx_t count, CastParameters& parameters,
                                idx_t& total, SPLIT&& split) {
  auto* const lists = FlatVector::GetDataMutable<list_entry_t>(result);
  return SplitTexts(source, result, count, parameters,
                    [&](idx_t row, const string_t& text) IRS_FORCE_INLINE {
                      const auto offset = total;
                      const bool ok = split(text);
                      lists[row] = {offset, total - offset};
                      return ok;
                    });
}

struct TextToList {
  static bool Cast(const Vector& source, Vector& result, idx_t count,
                   CastParameters& parameters) {
    const auto& cast_data = downCast<ChildCastData>(*parameters.cast_data);
    Vector texts(LogicalType::VARCHAR, PARTS_PER_ROW * count);
    StringVector::AddHeapReference(texts, source);
    NestedTextParts parts(texts);
    idx_t total = 0;
    const bool split = SplitTextsIntoLists(
      source, result, count, parameters, total, [&](const string_t& text) {
        return SplitListText(text, cast_data.delimiter, total, parts,
                             parameters);
      });

    ListVector::Reserve(result, total);
    const auto* const lists = FlatVector::GetData<list_entry_t>(result);
    const bool converted =
      CastParts(cast_data.child_cast_info, parameters.local_state, texts,
                ListVector::GetChildMutable(result), total, result, count,
                parameters.nullify_parent, parameters,
                [&](idx_t row) { return lists[row]; });
    // set the list size after the child cast, since the cast may have replaced
    // the child buffer
    ListVector::SetListSize(result, total);
    return split && converted;
  }
};

struct TextToStruct {
  static bool Cast(const Vector& source, Vector& result, idx_t count,
                   CastParameters& parameters) {
    Vector texts(TypeVisitor::ChildrenAsText(result.GetType()), count);
    auto& text_children = StructVector::GetEntries(texts);
    auto& result_children = StructVector::GetEntries(result);
    const bool named = result.GetType().id() != LogicalTypeId::TUPLE;

    StructFieldNames child_names;
    std::vector<NestedTextParts> children;
    children.reserve(text_children.size());
    for (idx_t c = 0; c < text_children.size(); c++) {
      auto& child = text_children[c];
      StringVector::AddHeapReference(child, source);
      FlatVector::ValidityMutable(child).SetAllInvalid(count);
      children.emplace_back(child);
      if (named) {
        child_names.exact.insert(
          {StructType::GetChildName(result.GetType(), c).GetIdentifierName(),
           c});
      }
    }

    child_names.last_keys.resize(named ? children.size() : 0);
    Vector key_strings(LogicalType::VARCHAR);
    bool all_converted = SplitTexts(
      source, result, count, parameters, [&](idx_t row, const string_t& text) {
        if (SplitStructText(text, row, child_names, key_strings, children)) {
          return true;
        }
        for (auto& child : children) {
          child.SetNull(row);
        }
        return false;
      });

    const auto& cast_data =
      downCast<StructBoundCastData>(*parameters.cast_data);
    const auto& states =
      downCast<StructCastLocalState>(*parameters.local_state).local_states;
    D_ASSERT(cast_data.child_cast_info.size() == result_children.size());
    for (idx_t c = 0; c < result_children.size(); c++) {
      all_converted &= CastParts(
        cast_data.child_cast_info[c], states[c], text_children[c],
        result_children[c], count, result, count, parameters.nullify_parent,
        parameters, [](idx_t row) { return list_entry_t{row, 1}; });
    }
    return all_converted;
  }
};

struct TextToMap {
  static std::unique_ptr<FunctionLocalState> InitLocalState(
    CastLocalStateParameters& parameters) {
    return std::make_unique<MapCastLocalState>(
      parameters, downCast<MapBoundCastData>(*parameters.cast_data));
  }

  static bool Cast(const Vector& source, Vector& result, idx_t count,
                   CastParameters& parameters) {
    Vector key_texts(LogicalType::VARCHAR, PARTS_PER_ROW * count);
    Vector value_texts(LogicalType::VARCHAR, PARTS_PER_ROW * count);
    StringVector::AddHeapReference(key_texts, source);
    StringVector::AddHeapReference(value_texts, source);
    NestedTextParts keys(key_texts);
    NestedTextParts values(value_texts);
    idx_t total = 0;
    bool all_converted = SplitTextsIntoLists(
      source, result, count, parameters, total, [&](const string_t& text) {
        return SplitMapText(text, total, keys, values, parameters);
      });

    ListVector::Reserve(result, total);
    auto& result_keys = MapVector::GetKeys(result);
    const auto& cast_data = downCast<MapBoundCastData>(*parameters.cast_data);
    const auto& states = downCast<MapCastLocalState>(*parameters.local_state);
    const auto* const lists = FlatVector::GetData<list_entry_t>(result);
    const auto entries_of = [&](idx_t row) { return lists[row]; };
    all_converted &=
      CastParts(cast_data.key_cast, states.key_state, key_texts, result_keys,
                total, result, count, true, parameters, entries_of);
    all_converted &=
      CastParts(cast_data.value_cast, states.value_state, value_texts,
                MapVector::GetValues(result), total, result, count,
                parameters.nullify_parent, parameters, entries_of);
    // set the list size after the child casts, since the casts may have
    // replaced the child buffers
    ListVector::SetListSize(result, total);

    if (!parameters.error_message) {
      MapVector::MapConversionVerify(result, count);
      return all_converted;
    }
    VectorTryCastData vector_cast_data(result, parameters);
    auto& validity = FlatVector::ValidityMutable(result);
    MapValidityChecker checker(result, result_keys);
    for (idx_t row = 0; row < count; row++) {
      if (!validity.RowIsValid(row)) {
        continue;
      }
      const auto reason = checker.CheckRow(row);
      if (reason != MapInvalidReason::VALID) {
        const bool null_key = reason == MapInvalidReason::NULL_KEY;
        HandleVectorCastError::Operation<string_t>(
          null_key ? "Map keys can not be NULL." : "Map keys must be unique.",
          validity, row, vector_cast_data,
          null_key ? ERRCODE_NULL_VALUE_NOT_ALLOWED
                   : ERRCODE_INVALID_PARAMETER_VALUE);
      }
    }
    return all_converted && vector_cast_data.all_converted;
  }
};

struct TextToArray {
  static bool Cast(const Vector& source, Vector& result, idx_t count,
                   CastParameters& parameters) {
    const idx_t array_size = ArrayType::GetSize(result.GetType());
    const auto child_count = array_size * count;
    Vector texts(LogicalType::VARCHAR, child_count);
    StringVector::AddHeapReference(texts, source);
    NestedTextParts parts(texts);
    auto& validity = FlatVector::ValidityMutable(result);
    bool all_lengths_match = true;
    const bool split = SplitTexts(
      source, result, count, parameters, [&](idx_t row, const string_t& text) {
        idx_t elements = 0;
        const bool ok = SplitArrayText(text, row * array_size, array_size,
                                       elements, parts, parameters);
        if (elements == array_size) {
          return ok;
        }
        if (std::exchange(all_lengths_match, false)) {
          HandleCastError::AssignError(
            absl::StrCat(
              MalformedNestedText(text, result.GetType()),
              ok ? ", the size of the array must match the destination type"
                 : ""),
            parameters, ERRCODE_INVALID_TEXT_REPRESENTATION);
        }
        validity.SetInvalid(row);
        return true;
      });
    if (validity.CanHaveNull()) {
      for (idx_t row = 0; row < count; row++) {
        if (!validity.RowIsValid(row)) {
          FlatVector::SetNulls(texts, row * array_size, (row + 1) * array_size);
        }
      }
    }

    const auto& cast_data = downCast<ChildCastData>(*parameters.cast_data);
    auto& elements = ArrayVector::GetChildMutable(result);
    const bool converted = CastParts(
      cast_data.child_cast_info, parameters.local_state, texts, elements,
      child_count, result, count, parameters.nullify_parent, parameters,
      [&](idx_t row) { return list_entry_t{row * array_size, array_size}; });
    elements.Flatten();
    return split && all_lengths_match && converted;
  }
};

template<typename T>
static bool TextToNestedCast(Vector& source, Vector& result, idx_t count,
                             CastParameters& parameters) {
  D_ASSERT(source.GetType().id() == LogicalTypeId::VARCHAR);
  if (source.GetVectorType() != VectorType::CONSTANT_VECTOR) {
    return T::Cast(source, result, count, parameters);
  }
  const bool converted = T::Cast(source, result, 1, parameters);
  // a child may be neither flat nor constant - a VARIANT child is shredded -
  // and setting the type directly would propagate into a buffer that cannot
  // represent it
  result.FlattenAndSetConstant();
  return converted;
}

BoundCastInfo DefaultCasts::StringToListCast(BindCastInput& input,
                                             const LogicalType& target,
                                             char delimiter) {
  auto child_cast =
    input.GetCastFunction(LogicalType::VARCHAR, ListType::GetChildType(target));
  if (child_cast.UsesFunction(&TextToNestedCast<TextToList>)) {
    delimiter = downCast<ChildCastData>(*child_cast.GetCastData()).delimiter;
  }
  return BoundCastInfo(
    &TextToNestedCast<TextToList>,
    std::make_unique<ChildCastData>(std::move(child_cast), delimiter),
    ChildCastData::InitLocalState);
}

namespace {

struct TextToTemporalValue {
  template<typename T>
  static bool Operation(string_t input, T& result, CastParameters& parameters) {
    if constexpr (std::is_same_v<T, interval_t>) {
      return Interval::FromCString(input.GetData(), input.GetSize(), result,
                                   parameters.error_message, parameters.strict);
    } else {
      return TextToTemporal<T>::Try(input, result, parameters);
    }
  }
};

struct TextToBlob {
  static bool Operation(string_t input, string_t& result, Vector& result_vector,
                        CastParameters& parameters) {
    const idx_t capacity = input.GetSize();
    result = StringVector::EmptyString(result_vector, capacity);
    idx_t result_size;
    if (!Blob::TryToBlob(input, data_ptr_cast(result.GetDataWriteable()),
                         result_size, parameters)) {
      return false;
    }
    result.SetSizeAndFinalize(UnsafeNumericCast<uint32_t>(result_size),
                              capacity);
    return true;
  }
};

struct TextToBit {
  static bool Operation(string_t input, string_t& result, Vector& result_vector,
                        CastParameters& parameters) {
    result =
      StringVector::EmptyString(result_vector, Bit::BitStringSize(input));
    return Bit::ToBit(input, result, parameters.error_message);
  }
};

struct TextToUUID {
  static bool Operation(string_t input, hugeint_t& result, Vector&,
                        CastParameters& parameters) {
    return UUID::FromString(input.AsView(), result, parameters.strict);
  }
};

struct TextToGeometry {
  static bool Operation(string_t input, string_t& result, Vector& result_vector,
                        CastParameters& parameters) {
    auto& heap = StringVector::GetStringHeap(result_vector);
    if (!parameters.error_message) {
      return Geometry::FromString(input, result, heap, parameters.strict,
                                  parameters.source_location);
    }
    // the caller collects errors (e.g. TRY_CAST) - report malformed WKT as a
    // cast error
    std::string error_message;
    if (Geometry::TryFromString(input, result, heap, error_message)) {
      return true;
    }
    HandleCastError::AssignError(error_message, parameters,
                                 ERRCODE_INVALID_TEXT_REPRESENTATION);
    return false;
  }
};

}  // namespace

BoundCastInfo DefaultCasts::StringCastSwitch(BindCastInput& input,
                                             const LogicalType& source,
                                             const LogicalType& target) {
  if (LogicalNumericTypes::Contains(target.id())) {
    return irs::Resolve<LogicalNumericTypes>(target.id(), []<typename T> {
      return BoundCastInfo(&StringParseCast<T>);
    });
  }
  if (LogicalTemporalTypes::Contains(target.id())) {
    return irs::Resolve<LogicalTemporalTypes>(target.id(), []<typename T> {
      return BoundCastInfo(
        &VectorCastHelpers::TryCastErrorLoop<string_t, T, TextToTemporalValue>);
    });
  }
  switch (target.id()) {
    case LogicalTypeId::BOOLEAN:
      return BoundCastInfo(
        &VectorCastHelpers::TryCastStrictLoop<string_t, bool, duckdb::TryCast>);
    case LogicalTypeId::DECIMAL:
      return BoundCastInfo(&VectorCastHelpers::ToDecimalCast<string_t>);
    case LogicalTypeId::ENUM:
      return irs::Resolve<EnumTypes>(
        target.InternalType(), []<typename T> { return StringEnumCast<T>; });
    case LogicalTypeId::BLOB:
      return BoundCastInfo(
        &VectorCastHelpers::TryCastStringLoop<string_t, string_t, TextToBlob>);
    case LogicalTypeId::BIT:
      return BoundCastInfo(
        &VectorCastHelpers::TryCastStringLoop<string_t, string_t, TextToBit>);
    case LogicalTypeId::UUID:
      return BoundCastInfo(
        &VectorCastHelpers::TryCastStringLoop<string_t, hugeint_t, TextToUUID>);
    case LogicalTypeId::GEOMETRY:
      return BoundCastInfo(
        &VectorCastHelpers::TryCastStringLoop<string_t, string_t,
                                              TextToGeometry>);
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
        &TextToNestedCast<TextToArray>,
        ChildCastData::Bind(
          input, LogicalType::ARRAY(LogicalType::VARCHAR, optional_idx()),
          target),
        ChildCastData::InitLocalState);
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::TUPLE:
      return BoundCastInfo(
        &TextToNestedCast<TextToStruct>,
        StructBoundCastData::BindStructToStructCast(
          input, TypeVisitor::ChildrenAsText(target), target),
        StructBoundCastData::InitStructCastLocalState);
    case LogicalTypeId::MAP:
      return BoundCastInfo(
        &TextToNestedCast<TextToMap>,
        MapBoundCastData::BindMapToMapCast(
          input, LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR),
          target),
        TextToMap::InitLocalState);
    case LogicalTypeId::BIGNUM:
      return BoundCastInfo(
        &VectorCastHelpers::TryCastStringLoop<string_t, bignum_t,
                                              TryCastToBignum>);
    default:
      return DefaultCasts::TryVectorNullCast;
  }
}

}  // namespace duckdb
