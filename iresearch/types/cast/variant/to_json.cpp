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

#include "iresearch/types/bignum.hpp"
#include "iresearch/types/bit.hpp"
#include "iresearch/types/blob.hpp"
#include "iresearch/types/cast/variant/json_writer.hpp"
#include "iresearch/types/geometry.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/text/timestamp.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/types/variant/visitor.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/flat.hpp"
#include "simdutf.h"

namespace duckdb {

//! ------------ Variant -> JSON ------------

namespace {

template<typename MEMBER, typename KEY, typename EMIT>
void WriteOrderedMembers(std::vector<MEMBER>& members, KEY&& key, EMIT&& emit) {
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
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
          ERR_MSG("Failed to write JSON: a string is not valid UTF-8"));
      }
      json.Writer().Raw(text);
    } else {
      json.Writer().String(text);
    }
  }

  template<typename CAST, typename T>
  static void WriteText(const T& value, VariantJSONWriter& json) {
    json.Scalar(CAST::MAX_LENGTH, !TEXT,
                [&](char* out) { return out + CAST::Write(value, out); });
  }

  template<typename T>
  static void WriteZoned(const T& value, VariantJSONWriter& json) {
    json.Scalar(TIMESTAMP_TZ_TEXT_MAX, !TEXT, [&](char* out) {
      return WriteDuckDBTimestampTz(value, json.Zone(), out);
    });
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
      json.Scalar(NumberText::SLACK, false,
                  [&](char* out) { return NumberText::WriteSigned(val, out); });
    } else {
      json.Scalar(NumberText::SLACK, false, [&](char* out) {
        return NumberText::WriteUnsigned(val, out);
      });
    }
  }

  static void VisitTime(dtime_t val, VariantJSONWriter& json) {
    WriteText<TimeToStringCast>(val, json);
  }

  static void VisitTimeNanos(dtime_ns_t val, VariantJSONWriter& json) {
    WriteText<TimeToStringCast>(val, json);
  }

  static void VisitTimeTZ(dtime_tz_t val, VariantJSONWriter& json) {
    WriteText<TimeTzToStringCast>(val, json);
  }

  static void VisitTimestampSec(timestamp_sec_t val, VariantJSONWriter& json) {
    VisitTimestamp(Cast::Operation<timestamp_sec_t, timestamp_t>(val), json);
  }

  static void VisitTimestampMs(timestamp_ms_t val, VariantJSONWriter& json) {
    VisitTimestamp(Cast::Operation<timestamp_ms_t, timestamp_t>(val), json);
  }

  static void VisitTimestamp(timestamp_t val, VariantJSONWriter& json) {
    WriteText<TimestampToStringCast>(val, json);
  }

  static void VisitTimestampNanos(timestamp_ns_t val, VariantJSONWriter& json) {
    WriteText<TimestampToStringCast>(val, json);
  }

  static void VisitTimestampTZ(timestamp_tz_t val, VariantJSONWriter& json) {
    WriteZoned(val, json);
  }

  static void VisitTimestampTZNanos(timestamp_tz_ns_t val,
                                    VariantJSONWriter& json) {
    WriteZoned(val, json);
  }

  static void VisitFloat(float val, VariantJSONWriter& json) {
    json.Writer().Float(val);
  }

  static void VisitDouble(double val, VariantJSONWriter& json) {
    json.Writer().Double(val);
  }

  static void VisitUUID(hugeint_t val, VariantJSONWriter& json) {
    json.Scalar(UUID::STRING_SIZE, !TEXT, [&](char* out) {
      BaseUUID::ToString(val, out);
      return out + UUID::STRING_SIZE;
    });
  }

  static void VisitDate(date_t val, VariantJSONWriter& json) {
    WriteText<DateToStringCast>(val, json);
  }

  static void VisitInterval(interval_t val, VariantJSONWriter& json) {
    json.Scalar(IntervalToStringCast::MAX_LENGTH, !TEXT, [&](char* out) {
      return out + IntervalToStringCast::Format(val, out);
    });
  }

  static void VisitString(const string_t& str, VariantJSONWriter& json) {
    WriteString(std::string_view(str.GetData(), str.GetSize()), json);
  }

  static void VisitBlob(const string_t& str, VariantJSONWriter& json) {
    const auto size = 2 + 2 * str.GetSize();
    const auto buffer = json.ScalarBuffer(size);
    Blob::ToHex(str.AsView(), buffer);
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
    const auto fraction = static_cast<uint8_t>(scale);
    json.Scalar(NumberText::SLACK, false, [&](char* out) {
      if constexpr (std::is_same_v<T, hugeint_t>) {
        return NumberText::WriteDecimal<hugeint_t>(
          val, static_cast<uint8_t>(width), fraction, out);
      } else {
        return NumberText::WriteDecimalWith<NumberText::Default>(val, fraction,
                                                                 out);
      }
    });
  }

  static void VisitDefault(VariantLogicalType type_id, const_data_ptr_t,
                           VariantJSONWriter&) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("VariantLogicalType(",
                            magic_enum::enum_name(type_id), ") not handled"));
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
  : writer(JSONWriteFlags::QUOTE_INF_AND_NAN), context(context_p) {}

VariantJSONWriter::~VariantJSONWriter() = default;

const TimestampTzZone* VariantJSONWriter::Zone() {
  if (!has_zone) {
    zone = context ? context->TimeZone() : nullptr;
    has_zone = true;
  }
  return zone.get();
}

char* VariantJSONWriter::ScalarBuffer(idx_t size) {
  if (scalar_buffer.size() < size) {
    scalar_buffer.resize(size);
  }
  return scalar_buffer.data();
}

std::vector<std::pair<std::string_view, uint32_t>>&
VariantJSONWriter::UnifiedMembers(idx_t depth) {
  while (unified_members.size() <= depth) {
    unified_members.push_back(
      std::make_unique<std::vector<std::pair<std::string_view, uint32_t>>>());
  }
  return *unified_members[depth];
}

std::vector<VariantObjectEntry>& VariantJSONWriter::NodeMembers(idx_t depth) {
  while (node_members.size() <= depth) {
    node_members.push_back(std::make_unique<std::vector<VariantObjectEntry>>());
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
      } catch (const irs::CharacterNotInRepertoire&) {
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
