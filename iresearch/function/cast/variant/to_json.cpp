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

#include <absl/algorithm/container.h>

#include <magic_enum/magic_enum.hpp>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/typedefs.hpp"
#include "iresearch/common/types/bignum.hpp"
#include "iresearch/common/types/bit.hpp"
#include "iresearch/common/types/blob.hpp"
#include "iresearch/common/types/geometry.hpp"
#include "iresearch/common/types/string_copy.hpp"
#include "iresearch/common/types/variant_visitor.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/function/cast/variant/variant_json_writer.hpp"
#include "simdutf.h"

namespace duckdb {

//! ------------ Variant -> JSON ------------

namespace {

template<typename MEMBER, typename KEY, typename EMIT>
void WriteOrderedMembers(irs::TrackedVector<MEMBER>& members, KEY&& key,
                         EMIT&& emit) {
  const auto by_key = [&](const MEMBER& lhs, const MEMBER& rhs) {
    return key(lhs) < key(rhs);
  };
  if (!absl::c_is_sorted(members, by_key)) {
    absl::c_stable_sort(members, by_key);
  }
  for (idx_t i = 0; i < members.size();) {
    auto last = i;
    while (last + 1 < members.size() &&
           key(members[last + 1]) == key(members[i])) {
      last++;
    }
    emit(members[last]);
    i = last + 1;
  }
}

template<bool TEXT>
struct JSONConverterBase {
  using result_type = void;

  static void WriteString(std::string_view text, VariantJSONWriter& json) {
    if constexpr (TEXT) {
      if (!simdutf::validate_utf8(text.data(), text.size())) {
        throw SerializationException(
          "Failed to write JSON: a string is not valid UTF-8");
      }
      json.Writer().Raw(text);
    } else {
      json.Writer().String(text);
    }
  }

  template<typename T>
  static void WriteScalar(LogicalTypeId type, const T& value,
                          VariantJSONWriter& json) {
    json.WriteScalar(type, 0, 0, &value, TEXT);
  }

  static void VisitNull(VariantJSONWriter& json) { json.Writer().Null(); }

  static void VisitBoolean(bool val, VariantJSONWriter& json) {
    json.Writer().Boolean(val);
  }

  template<typename T>
  static void VisitInteger(T val, VariantJSONWriter& json) {
    if constexpr (std::is_same_v<T, int8_t> || std::is_same_v<T, int16_t> ||
                  std::is_same_v<T, int32_t> || std::is_same_v<T, int64_t> ||
                  std::is_same_v<T, uint8_t> || std::is_same_v<T, uint16_t> ||
                  std::is_same_v<T, uint32_t>) {
      json.Writer().SignedInteger(val);
    } else if constexpr (std::is_same_v<T, uint64_t>) {
      json.Writer().UnsignedInteger(val);
    } else if constexpr (std::is_same_v<T, hugeint_t>) {
      WriteScalar(LogicalType::HUGEINT, val, json);
    } else {
      WriteScalar(LogicalType::UHUGEINT, val, json);
    }
  }

  static void VisitTime(dtime_t val, VariantJSONWriter& json) {
    WriteScalar(LogicalType::TIME, val, json);
  }

  static void VisitTimeNanos(dtime_ns_t val, VariantJSONWriter& json) {
    WriteScalar(LogicalType::TIME_NS, val, json);
  }

  static void VisitTimeTZ(dtime_tz_t val, VariantJSONWriter& json) {
    WriteScalar(LogicalType::TIME_TZ, val, json);
  }

  static void VisitTimestampSec(timestamp_sec_t val, VariantJSONWriter& json) {
    WriteScalar(LogicalType::TIMESTAMP_S, val, json);
  }

  static void VisitTimestampMs(timestamp_ms_t val, VariantJSONWriter& json) {
    WriteScalar(LogicalType::TIMESTAMP_MS, val, json);
  }

  static void VisitTimestamp(timestamp_t val, VariantJSONWriter& json) {
    WriteScalar(LogicalType::TIMESTAMP, val, json);
  }

  static void VisitTimestampNanos(timestamp_ns_t val, VariantJSONWriter& json) {
    WriteScalar(LogicalType::TIMESTAMP_NS, val, json);
  }

  static void VisitTimestampTZ(timestamp_tz_t val, VariantJSONWriter& json) {
    WriteScalar(LogicalType::TIMESTAMP_TZ, val, json);
  }

  static void VisitTimestampTZNanos(timestamp_tz_ns_t val,
                                    VariantJSONWriter& json) {
    WriteScalar(LogicalType::TIMESTAMP_TZ_NS, val, json);
  }

  static void VisitFloat(float val, VariantJSONWriter& json) {
    json.Writer().Float(val);
  }

  static void VisitDouble(double val, VariantJSONWriter& json) {
    json.Writer().Double(val);
  }

  static void VisitUUID(hugeint_t val, VariantJSONWriter& json) {
    WriteScalar(LogicalType::UUID, val, json);
  }

  static void VisitDate(date_t val, VariantJSONWriter& json) {
    WriteScalar(LogicalType::DATE, val, json);
  }

  static void VisitInterval(interval_t val, VariantJSONWriter& json) {
    WriteScalar(LogicalType::INTERVAL, val, json);
  }

  static void VisitString(const string_t& str, VariantJSONWriter& json) {
    WriteString(std::string_view(str.GetData(), str.GetSize()), json);
  }

  static void VisitBlob(const string_t& str, VariantJSONWriter& json) {
    const auto size = Blob::GetStringSize(str);
    const auto buffer = json.ScalarBuffer(size);
    Blob::ToString(str, buffer);
    WriteString(std::string_view(buffer, size), json);
  }

  static void VisitBignum(const string_t& str, VariantJSONWriter& json) {
    json.Writer().Raw(Bignum::BignumToVarchar(bignum_t(str)));
  }

  static void VisitGeometry(const string_t& str, VariantJSONWriter& json) {
    auto& writer = json.Writer();
    char* cursor = writer.RawSpace(Geometry::TextBound(str) + 2);
    if constexpr (!TEXT) {
      *cursor++ = '"';
    }
    cursor = Geometry::WriteText(str, cursor);
    if constexpr (!TEXT) {
      *cursor++ = '"';
    }
    writer.RawEnd(cursor);
  }

  static void VisitBitstring(const string_t& str, VariantJSONWriter& json) {
    const auto size = Bit::BitLength(str);
    const auto buffer = json.ScalarBuffer(size);
    Bit::ToString(str, buffer);
    WriteString(std::string_view(buffer, size), json);
  }

  template<typename T>
  static void VisitDecimal(T val, uint32_t width, uint32_t scale,
                           VariantJSONWriter& json) {
    json.WriteScalar(LogicalTypeId::DECIMAL, static_cast<uint8_t>(width),
                     static_cast<uint8_t>(scale), &val, TEXT);
  }

  static void VisitDefault(VariantLogicalType type_id, const_data_ptr_t,
                           VariantJSONWriter&) {
    throw InternalException("VariantLogicalType(%s) not handled",
                            magic_enum::enum_name(type_id));
  }
};

struct JSONConverter : JSONConverterBase<false> {
  static void VisitArray(const UnifiedVariantVectorData& variant, idx_t row,
                         const VariantNestedData& nested_data, idx_t depth,
                         VariantJSONWriter& json) {
    json.Writer().StartArray();
    VariantVisitor<JSONConverter>::VisitArrayItems(variant, row, nested_data,
                                                   depth, json);
    json.Writer().EndArray();
  }

  static void VisitObject(const UnifiedVariantVectorData& variant, idx_t row,
                          const VariantNestedData& nested_data, idx_t depth,
                          VariantJSONWriter& json) {
    auto& members = json.UnifiedMembers(depth);
    members.clear();
    for (idx_t i = 0; i < nested_data.child_count; i++) {
      const auto child = nested_data.children_idx + i;
      const auto& key = variant.GetKey(row, variant.GetKeysIndex(row, child));
      members.emplace_back(std::string_view(key.GetData(), key.GetSize()),
                           variant.GetValuesIndex(row, child));
    }
    json.Writer().StartObject();
    WriteOrderedMembers(
      members,
      [](const std::pair<std::string_view, uint32_t>& member) {
        return member.first;
      },
      [&](const std::pair<std::string_view, uint32_t>& member) {
        json.Writer().Key(member.first);
        VariantVisitor<JSONConverter>::Visit(variant, row, member.second,
                                             depth + 1, json);
      });
    json.Writer().EndObject();
  }
};

template<bool TEXT>
struct NodeJSONConverter : JSONConverterBase<TEXT> {
  static void VisitArray(const VariantNode& variant, idx_t depth,
                         VariantJSONWriter& json) {
    json.Writer().StartArray();
    VariantVisitor<NodeJSONConverter<false>>::VisitArrayItems(variant, depth,
                                                              json);
    json.Writer().EndArray();
  }

  static void VisitObject(const VariantNode& variant, idx_t depth,
                          VariantJSONWriter& json) {
    auto& members = json.NodeMembers(depth);
    members.clear();
    for (const auto& entry :
         variant.GetObjectChildren(VariantIterationOrder::INTERNAL)) {
      members.push_back(entry);
    }
    json.Writer().StartObject();
    WriteOrderedMembers(
      members,
      [](const VariantObjectEntry& member) {
        return std::string_view(member.key.GetData(), member.key.GetSize());
      },
      [&](const VariantObjectEntry& member) {
        json.Writer().Key(
          std::string_view(member.key.GetData(), member.key.GetSize()));
        VariantVisitor<NodeJSONConverter<false>>::Visit(member.value, depth + 1,
                                                        json);
      });
    json.Writer().EndObject();
  }
};

}  // namespace

VariantJSONWriter::VariantJSONWriter(optional_ptr<ClientContext> context_p)
  : writer(JSONWriteFlags::ALLOW_INF_AND_NAN), context(context_p) {}

VariantJSONWriter::~VariantJSONWriter() = default;

void VariantJSONWriter::WriteScalar(LogicalTypeId id, uint8_t width,
                                    uint8_t scale, const void* value,
                                    bool text) {
  auto& entry = id == LogicalTypeId::DECIMAL
                  ? decimals[(static_cast<uint32_t>(width) << 8) | scale]
                  : scalars[static_cast<uint8_t>(id)];
  if (!entry) {
    const auto type = id == LogicalTypeId::DECIMAL
                        ? LogicalType::DECIMAL(width, scale)
                        : LogicalType(id);
    entry = std::make_unique<ScalarText>();
    entry->format.sel = FlatVector::IncrementalSelectionVector();
    entry->format.physical_type = type.InternalType();
    entry->format.data = static_cast<const_data_ptr_t>(value);
    const bool zoned =
      id == LogicalTypeId::TIMESTAMP_TZ || id == LogicalTypeId::TIMESTAMP_TZ_NS;
    if (zoned && context && !zone) {
      zone = TimestampTzZone::ForContext(*context);
    }
    ValueTextFraming framing;
    framing.null_text = JSONStringWriter::NULL_TEXT;
    framing.zone = zone.get();
    entry->column =
      entry->value_text.Bind<TextForm::Json>(type, entry->format, framing);
  }
  entry->format.data = static_cast<const_data_ptr_t>(value);
  uint32_t size;
  entry->column.size(entry->column, 0, 1, &size);
  char* const out = writer.RawSpace(size + STRING_COPY_SLACK);
  char* cursor = out;
  entry->column.write(entry->column, 0, 1, &cursor);
  if (text && cursor - out >= 2 && *out == '"') {
    const auto inner = NumericCast<idx_t>(cursor - out) - 2;
    memmove(out, out + 1, inner);
    cursor = out + inner;
  }
  writer.RawEnd(cursor);
}

char* VariantJSONWriter::ScalarBuffer(idx_t size) {
  if (scalar_buffer.size() < size) {
    scalar_buffer.resize(size);
  }
  return scalar_buffer.data();
}

irs::TrackedVector<std::pair<std::string_view, uint32_t>>&
VariantJSONWriter::UnifiedMembers(idx_t depth) {
  while (unified_members.size() <= depth) {
    unified_members.push_back(
      std::make_unique<
        irs::TrackedVector<std::pair<std::string_view, uint32_t>>>());
  }
  return *unified_members[depth];
}

irs::TrackedVector<VariantObjectEntry>& VariantJSONWriter::NodeMembers(
  idx_t depth) {
  while (node_members.size() <= depth) {
    node_members.push_back(
      std::make_unique<irs::TrackedVector<VariantObjectEntry>>());
  }
  return *node_members[depth];
}

template<typename VISIT>
std::optional<string_t> VariantJSONWriter::Into(StringHeap& target,
                                                idx_t blob_size,
                                                std::string& error,
                                                VISIT&& visit) {
  string_t result;
  const bool written =
    JSONWriteToHeap(target, 2 * blob_size, writer, result, [&] {
      try {
        visit();
      } catch (SerializationException&) {
        return false;
      }
      return true;
    });
  if (!written) {
    error = "Failed to serialize JSON: invalid utf-8 encoding in string";
    return {};
  }
  return result;
}

std::optional<string_t> VariantJSONWriter::Write(
  const UnifiedVariantVectorData& variant, idx_t row, uint32_t values_idx,
  StringHeap& target, std::string& error) {
  return Into(target, variant.GetData(row).GetSize(), error, [&] {
    VariantVisitor<JSONConverter>::Visit(variant, row, values_idx, 0, *this);
  });
}

std::optional<string_t> VariantJSONWriter::WriteText(const VariantNode& variant,
                                                     StringHeap& target,
                                                     std::string& error) {
  return Into(target, variant.BlobSize(), error, [&] {
    VariantVisitor<NodeJSONConverter<true>>::Visit(variant, 0, *this);
  });
}

}  // namespace duckdb
