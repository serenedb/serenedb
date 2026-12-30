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

#pragma once

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/variant/to_variant_fwd.hpp"
#include "iresearch/types/decimal.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/text/parse.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/variant/utils.hpp"
#include "iresearch/utils/containers/string_map_set.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/utils/serializer/encoding_util.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/selection.hpp"

namespace duckdb::variant {

struct JSONObjectMembers {
 public:
  struct Member {
    string_t key;
    const JSONNode* value;
  };

  static constexpr idx_t MAX_SCANNED_SIZE = 16;

 public:
  void Push(const JSONNode& obj) {
    const auto begin = members.size();
    const auto scanned = obj.size <= MAX_SCANNED_SIZE;
    if (!scanned) {
      positions.clear();
      positions.reserve(obj.size);
    }
    for (auto& key : obj.Keys()) {
      const Member member{string_t(key.GetString()), &key + 1};
      auto position = begin;
      if (scanned) {
        while (position < members.size() &&
               members[position].key != member.key) {
          position++;
        }
      } else {
        position =
          positions.try_emplace(member.key, members.size()).first->second;
      }
      if (position == members.size()) {
        members.push_back(member);
      } else {
        members[position].value = member.value;
      }
    }
  }

 public:
  irs::TrackedVector<Member> members;
  irs::TrackedFlatHashMap<string_t, idx_t, StringHash> positions;
};

//! Traversal state of an ARRAY or OBJECT whose children are still being
//! converted
struct JSONConversionFrame {
  //! Whether this frame belongs to an OBJECT (ARRAY otherwise)
  bool is_object = false;
  //! The keys index reserved for the OBJECT's next key
  uint32_t key_index = 0;
  //! Iteration state of an ARRAY
  JSONNodeRange::Iterator arr_iter{};
  idx_t members_begin = 0;
  idx_t members_end = 0;
  //! The next OBJECT entry to convert
  idx_t member_index = 0;
  //! The children index reserved for the container's next child
  idx_t child_index = 0;
};

struct JSONConversionStack {
  irs::TrackedVector<JSONConversionFrame> frames;
  JSONObjectMembers object_members;
};

template<bool WRITE_DATA>
static JSONConversionFrame ConvertJSONArray(const JSONNode& arr,
                                            ToVariantGlobalResultData& result,
                                            idx_t result_index) {
  JSONConversionFrame frame;
  frame.arr_iter = arr.Elements().begin();

  auto& variant = result.variant;

  auto children_offset_data = OffsetData::GetChildren(result.offsets);
  auto values_offset_data = OffsetData::GetValues(result.offsets);
  auto blob_offset_data = OffsetData::GetBlob(result.offsets);

  WriteVariantMetadata<WRITE_DATA>(result, result_index, values_offset_data,
                                   blob_offset_data[result_index], nullptr, 0,
                                   VariantLogicalType::ARRAY);

  uint32_t count = arr.size;
  if constexpr (WRITE_DATA) {
    frame.child_index = variant.children_data[result_index].offset +
                        children_offset_data[result_index];
  }
  WriteContainerData<WRITE_DATA>(result.variant, result_index,
                                 blob_offset_data[result_index], count,
                                 children_offset_data[result_index]);

  //! Reserve these indices for the array
  children_offset_data[result_index] += count;
  return frame;
}

template<bool WRITE_DATA>
static JSONConversionFrame ConvertJSONObject(
  const JSONNode& obj, ToVariantGlobalResultData& result, idx_t result_index,
  JSONObjectMembers& object_members) {
  JSONConversionFrame frame;
  frame.is_object = true;
  frame.members_begin = object_members.members.size();
  object_members.Push(obj);
  frame.members_end = object_members.members.size();
  frame.member_index = frame.members_begin;

  auto keys_offset_data = OffsetData::GetKeys(result.offsets);
  auto children_offset_data = OffsetData::GetChildren(result.offsets);
  auto values_offset_data = OffsetData::GetValues(result.offsets);
  auto blob_offset_data = OffsetData::GetBlob(result.offsets);

  WriteVariantMetadata<WRITE_DATA>(result, result_index, values_offset_data,
                                   blob_offset_data[result_index], nullptr, 0,
                                   VariantLogicalType::OBJECT);

  auto& variant = result.variant;
  uint32_t count =
    NumericCast<uint32_t>(frame.members_end - frame.members_begin);
  if constexpr (WRITE_DATA) {
    frame.child_index = variant.children_data[result_index].offset +
                        children_offset_data[result_index];
  }
  WriteContainerData<WRITE_DATA>(result.variant, result_index,
                                 blob_offset_data[result_index], count,
                                 children_offset_data[result_index]);

  frame.key_index = keys_offset_data[result_index];
  //! Reserve these indices for the object
  children_offset_data[result_index] += count;
  keys_offset_data[result_index] += count;
  return frame;
}

template<bool WRITE_DATA>
static bool ConvertJSONPrimitive(const JSONNode& val,
                                 ToVariantGlobalResultData& result,
                                 idx_t result_index, bool is_root) {
  auto& variant = result.variant;
  auto values_offset_data = OffsetData::GetValues(result.offsets);
  auto blob_offset_data = OffsetData::GetBlob(result.offsets);
  auto blob_data =
    data_ptr_cast(variant.blob_data[result_index].GetDataWriteable());

  switch (val.type) {
    case JSONValueType::STRING: {
      WriteVariantMetadata<WRITE_DATA>(result, result_index, values_offset_data,
                                       blob_offset_data[result_index], nullptr,
                                       0, VariantLogicalType::VARCHAR);
      uint32_t length = val.size;
      auto length_varint_size = EncodingUtil::LEB128Size(length);
      if constexpr (WRITE_DATA) {
        auto str_blob_data = blob_data + blob_offset_data[result_index];
        EncodingUtil::EncodeUnsignedLEB128(str_blob_data, length);
        memcpy(str_blob_data + length_varint_size, const_data_ptr_cast(val.str),
               length);
      }
      blob_offset_data[result_index] += length_varint_size + length;
      break;
    }
    case JSONValueType::BOOLEAN: {
      WriteVariantMetadata<WRITE_DATA>(
        result, result_index, values_offset_data,
        blob_offset_data[result_index], nullptr, 0,
        val.boolean ? VariantLogicalType::BOOL_TRUE
                    : VariantLogicalType::BOOL_FALSE);
      break;
    }
    case JSONValueType::UNSIGNED_INTEGER: {
      WriteVariantMetadata<WRITE_DATA>(result, result_index, values_offset_data,
                                       blob_offset_data[result_index], nullptr,
                                       0, VariantLogicalType::UINT64);
      if constexpr (WRITE_DATA) {
        auto value = val.unsigned_integer;
        memcpy(blob_data + blob_offset_data[result_index],
               const_data_ptr_cast(&value), sizeof(uint64_t));
      }
      blob_offset_data[result_index] += sizeof(uint64_t);
      break;
    }
    case JSONValueType::SIGNED_INTEGER: {
      WriteVariantMetadata<WRITE_DATA>(result, result_index, values_offset_data,
                                       blob_offset_data[result_index], nullptr,
                                       0, VariantLogicalType::INT64);
      if constexpr (WRITE_DATA) {
        auto value = val.signed_integer;
        memcpy(blob_data + blob_offset_data[result_index],
               const_data_ptr_cast(&value), sizeof(int64_t));
      }
      blob_offset_data[result_index] += sizeof(int64_t);
      break;
    }
    case JSONValueType::RAW:
    case JSONValueType::DOUBLE: {
      WriteVariantMetadata<WRITE_DATA>(result, result_index, values_offset_data,
                                       blob_offset_data[result_index], nullptr,
                                       0, VariantLogicalType::DOUBLE);
      double value;
      if constexpr (WRITE_DATA) {
        if (val.type == JSONValueType::RAW) {
          const auto token = val.GetString();
          const auto parsed = TextParse::Float<TextForm::Json>(
            token.data(), token.size(), token.data() + token.size(), '.',
            value);
          if (parsed.failure != TextFailure::NONE) {
            return false;
          }
        } else {
          value = val.real;
        }
        memcpy(blob_data + blob_offset_data[result_index],
               const_data_ptr_cast(&value), sizeof(double));
      }
      blob_offset_data[result_index] += sizeof(double);
      break;
    }
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unknown JSON value type in ConvertJSON"));
  }
  return true;
}

//! Convert a single value, pushing a frame for containers so their children are
//! converted iteratively
template<bool WRITE_DATA, bool IGNORE_NULLS>
static bool ConvertJSONValue(const JSONNode& val,
                             ToVariantGlobalResultData& result,
                             idx_t result_index, bool is_root,
                             JSONConversionStack& stack) {
  if (val.type == JSONValueType::JSON_NULL) {
    if constexpr (!IGNORE_NULLS) {
      auto values_offset_data = OffsetData::GetValues(result.offsets);
      auto blob_offset_data = OffsetData::GetBlob(result.offsets);
      HandleVariantNull<WRITE_DATA>(result, result_index, values_offset_data,
                                    blob_offset_data[result_index], nullptr, 0,
                                    is_root);
    }
    return true;
  }
  if (val.type == JSONValueType::ARRAY) {
    stack.frames.push_back(
      ConvertJSONArray<WRITE_DATA>(val, result, result_index));
    return true;
  }
  if (val.type == JSONValueType::OBJECT) {
    stack.frames.push_back(ConvertJSONObject<WRITE_DATA>(
      val, result, result_index, stack.object_members));
    return true;
  }
  return ConvertJSONPrimitive<WRITE_DATA>(val, result, result_index, is_root);
}

//! Convert a JSON document with an explicit stack so deeply nested input cannot
//! overflow the thread stack
template<bool WRITE_DATA, bool IGNORE_NULLS>
static bool ConvertJSON(const JSONNode& val, ToVariantGlobalResultData& result,
                        idx_t result_index, bool is_root,
                        JSONConversionStack& stack) {
  auto& frames = stack.frames;
  auto& members = stack.object_members.members;
  D_ASSERT(frames.empty() && members.empty());
  if (!ConvertJSONValue<WRITE_DATA, IGNORE_NULLS>(val, result, result_index,
                                                  is_root, stack)) {
    return false;
  }

  auto& variant = result.variant;
  auto values_offset_data = OffsetData::GetValues(result.offsets);
  while (!frames.empty()) {
    auto& frame = frames.back();
    const JSONNode* child;
    if (frame.is_object) {
      if (frame.member_index == frame.members_end) {
        members.resize(frame.members_begin);
        frames.pop_back();
        continue;
      }
      const auto member = members[frame.member_index++];
      if constexpr (WRITE_DATA) {
        auto keys_index = frame.key_index++;
        auto dictionary_index = result.GetOrCreateIndex(member.key);
        auto& keys_list_entry = variant.keys_data[result_index];

        //! Set the keys_index
        variant.keys_index_data[frame.child_index] = keys_index;
        //! Set the values_index
        variant.values_index_data[frame.child_index++] =
          values_offset_data[result_index];
        result.keys_selvec.set_index(keys_list_entry.offset + keys_index,
                                     dictionary_index);
      }
      child = member.value;
    } else {
      if (frame.arr_iter.remaining == 0) {
        frames.pop_back();
        continue;
      }
      child = &*frame.arr_iter;
      ++frame.arr_iter;
      if constexpr (WRITE_DATA) {
        //! Set the child index
        variant.keys_index_validity.SetInvalid(frame.child_index);
        variant.values_index_data[frame.child_index++] =
          values_offset_data[result_index];
      }
    }
    //! Converting the child may push a new frame, invalidating 'frame'
    if (!ConvertJSONValue<WRITE_DATA, false>(*child, result, result_index,
                                             false, stack)) {
      return false;
    }
  }
  return true;
}

template<bool WRITE_DATA, bool IGNORE_NULLS>
bool ConvertJSONToVariant(
  ToVariantSourceData& source, ToVariantGlobalResultData& result, idx_t count,
  optional_ptr<const SelectionVector> selvec,
  optional_ptr<const SelectionVector> values_index_selvec, const bool is_root) {
  D_ASSERT(source.vec.GetType().IsJSONType());

  auto& source_format = source.source_format;
  auto source_data = source_format.GetData<string_t>(source_format);

  auto values_offset_data = OffsetData::GetValues(result.offsets);
  auto blob_offset_data = OffsetData::GetBlob(result.offsets);

  auto& variant = result.variant;
  auto& inputs = result.json_inputs;
  JSONParseError error;
  JSONConversionStack stack;
  for (idx_t i = 0; i < count; i++) {
    auto source_index = source[i];
    auto result_index = selvec ? selvec->get_index(i) : i;

    if (!source_format.validity.RowIsValid(source_index)) {
      if constexpr (!IGNORE_NULLS) {
        HandleVariantNull<WRITE_DATA>(result, result_index, values_offset_data,
                                      blob_offset_data[result_index],
                                      values_index_selvec, i, is_root);
      }
      continue;
    }

    if (WRITE_DATA && values_index_selvec) {
      //! Write the 'values_index' for the parent of this column
      variant.values_index_data[values_index_selvec->get_index(i)] =
        values_offset_data[result_index];
    }

    auto& val = source_data[source_index];
    auto root =
      WRITE_DATA ? inputs.Parsed(val, error) : inputs.Parse(val, error);
    if (!root) {
      if constexpr (!IGNORE_NULLS) {
        HandleVariantNull<WRITE_DATA>(result, result_index, values_offset_data,
                                      blob_offset_data[result_index],
                                      values_index_selvec, i, is_root);
      }
      continue;
    }

    if (!ConvertJSON<WRITE_DATA, IGNORE_NULLS>(*root, result, result_index,
                                               is_root, stack)) {
      return false;
    }
  }
  return true;
}

}  // namespace duckdb::variant
