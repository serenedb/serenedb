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

#pragma once

#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include "iresearch/types/bit.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/text/form.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/icu/datetime/tz_calendar.hpp"
#include "iresearch/utils/json/document.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/formats/values/serialize.hpp"
#include "server/function/types/xml.hpp"

namespace irs::pg {

// Lazily-built, per-context cache of a record type's field deserializers --
// the deserialize twin of serialize's TypesSerializationCache. Defined below
// (needs DeserializationFunction); held by pointer so DeserializeContext stays
// a trivial aggregate when no record types are decoded.
struct RecordDeserializers;

struct InputFailure {
  duckdb::TextParsed parsed{duckdb::TextFailure::NONE, 0};
};

struct DeserializeContext {
  std::unique_ptr<RecordDeserializers> record_cache;
  std::unique_ptr<duckdb::Calendar> session_calendar;
  std::shared_ptr<const duckdb::ZoneLUT> session_lut;
  irs::containers::FlatHashMap<std::string, std::unique_ptr<duckdb::Calendar>>
    named_calendars;
  duckdb::ClientContext* client = nullptr;
  duckdb::timestamp_t today{0};
  std::optional<XmlOption> xml_option;
  bool string_t_fields = false;
  bool numeric_nan_as_null = false;
  bool trusted_text = false;
  std::exception_ptr column_error;
  InputFailure failure;
  InputFailure column_failure;
  std::optional<duckdb::JSONTreeParser> json;
  std::vector<std::string_view> text_elements;
  std::deque<std::string> text_scratch;
  size_t text_depth = 0;

  duckdb::Calendar* CalendarFor(std::string_view tz_name);
  XmlOption SessionXmlOption();
  duckdb::JSONTreeParser& Json() {
    if (!json) {
      json.emplace(duckdb::JSON_TYPE_READ_FLAGS);
    }
    return *json;
  }
};

void FillDeserializeContext(duckdb::ClientContext& client,
                            DeserializeContext& context);

// A decoder parses the PG-wire bytes of one field and stores the result through
// a Sink. Two sinks share one set of decoders: COPY FROM decodes directly into
// the output chunk's column vectors (VectorSink), and bind parameters decode
// straight into a duckdb::Value (ValueSink) -- no per-param scratch Vector.
//
// The store primitives split into three groups: Fixed<T> covers every type
// Value::CreateValue maps faithfully (all the numerics, temporals and
// hugeints); Varchar handles plain text; and the type-specific Blob/Uuid/Bit/
// Geometry/Decimal/Enum exist only because CreateValue would build the wrong
// Value for them. SetNull writes a NULL slot (nested children only).
//
// For VarFormat::Text, `data` is the already-unescaped field body: COPY text
// un-escaping happens in the copy reader and bind text values arrive raw, so
// the decoder only parses the canonical text form (no CopyText escaping
// concern).

// COPY FROM target: decode into vec[row].
struct VectorSink {
  duckdb::Vector& vec;
  duckdb::idx_t row;

  const duckdb::LogicalType& Type() const { return vec.GetType(); }

  template<typename T>
  void Fixed(T v) {
    static_assert(!std::is_same_v<T, duckdb::string_t>);
    duckdb::FlatVector::GetDataMutable<T>(vec)[row] = v;
  }

  void Varchar(std::string_view s) {
    auto& slot = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec)[row];
    if (s.size() <= duckdb::string_t::INLINE_LENGTH) {
      slot = duckdb::string_t{s.data(), static_cast<uint32_t>(s.size())};
      return;
    }
    slot = duckdb::StringVector::AddStringOrBlob(vec, s.data(), s.size());
  }

  void Blob(duckdb::string_t v) {
    duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec)[row] =
      duckdb::StringVector::CopyBlob(vec, v);
  }

  duckdb::TextParsed ByteaText(std::string_view text);

  // `bits` is the "0101" bit-char form; the cast packs it into the bitstring.
  bool Bit(std::string_view bits) {
    duckdb::CastParameters params(/*strict=*/true, nullptr);
    duckdb::string_t result;
    if (!duckdb::TryCastToBit::Operation(duckdb::string_t::Unsafe(bits), result,
                                         vec, params)) {
      return false;
    }
    duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec)[row] = result;
    return true;
  }

  void BitBytes(const uint8_t* bytes, duckdb::idx_t bits) {
    auto target = duckdb::StringVector::EmptyString(
      vec, duckdb::Bit::ComputeBitstringLen(bits));
    duckdb::Bit::FromLeftAligned(bytes, bits, target);
    duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec)[row] = target;
  }

  template<typename Read>
  bool Geometry(Read&& read) {
    return read(duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec)[row],
                duckdb::StringVector::GetStringHeap(vec));
  }

  void Uuid(duckdb::hugeint_t v) {
    duckdb::FlatVector::GetDataMutable<duckdb::hugeint_t>(vec)[row] = v;
  }

  void Tsquery(std::string_view text);

  template<typename Phys>
  void Decimal(Phys v, uint8_t, uint8_t) {
    duckdb::FlatVector::GetDataMutable<Phys>(vec)[row] = v;
  }

  template<typename Phys>
  void Enum(Phys v) {
    duckdb::FlatVector::GetDataMutable<Phys>(vec)[row] = v;
  }

  void SetNull() { duckdb::FlatVector::SetNull(vec, row, true); }
};

// Bind parameter target: decode into a single duckdb::Value.
struct ValueSink {
  const duckdb::LogicalType& type;
  duckdb::Value& out;

  const duckdb::LogicalType& Type() const { return type; }

  template<typename T>
  void Fixed(T v) {
    out = duckdb::Value::CreateValue(v).WithType(type);
  }

  void Varchar(std::string_view s) { out = duckdb::Value(s); }

  void Blob(duckdb::string_t v) {
    out = duckdb::Value::BLOB(duckdb::const_data_ptr_cast(v.GetData()),
                              v.GetSize());
  }

  duckdb::TextParsed ByteaText(std::string_view text);

  // The bitstring cast needs a Vector for its heap; bind BIT is rare, so pack
  // through a one-slot scratch and lift out the Value rather than duplicating
  // the bit-packing logic non-throwing here.
  bool Bit(std::string_view bits) {
    duckdb::Vector scratch{duckdb::LogicalType::BIT, 1};
    duckdb::CastParameters params(/*strict=*/true, nullptr);
    duckdb::string_t result;
    if (!duckdb::TryCastToBit::Operation(duckdb::string_t::Unsafe(bits), result,
                                         scratch, params)) {
      return false;
    }
    out = duckdb::Value::BIT(duckdb::const_data_ptr_cast(result.GetData()),
                             result.GetSize());
    return true;
  }

  void BitBytes(const uint8_t* bytes, duckdb::idx_t bits) {
    duckdb::StringHeap heap;
    auto target = heap.EmptyString(duckdb::Bit::ComputeBitstringLen(bits));
    duckdb::Bit::FromLeftAligned(bytes, bits, target);
    out = duckdb::Value::BIT(duckdb::const_data_ptr_cast(target.GetData()),
                             target.GetSize());
  }

  template<typename Read>
  bool Geometry(Read&& read) {
    duckdb::StringHeap heap;
    duckdb::string_t geometry;
    if (!read(geometry, heap)) {
      return false;
    }
    out = duckdb::Value::GEOMETRY(
            duckdb::const_data_ptr_cast(geometry.GetData()), geometry.GetSize())
            .WithType(type);
    return true;
  }

  void Uuid(duckdb::hugeint_t v) { out = duckdb::Value::UUID(v); }

  void Tsquery(std::string_view text);

  template<typename Phys>
  void Decimal(Phys v, uint8_t width, uint8_t scale) {
    out = duckdb::Value::DECIMAL(v, width, scale);
  }

  template<typename Phys>
  void Enum(Phys v) {
    out = duckdb::Value::ENUM(static_cast<uint64_t>(v), type);
  }

  void SetNull() { out = duckdb::Value(type); }
};

struct ColumnSink {};

struct ElementsSink {};

template<typename Sink>
struct DecoderOf {
  using Type = bool (*)(DeserializeContext& context, std::string_view data,
                        Sink& sink);
};

template<>
struct DecoderOf<ColumnSink> {
  using Type = duckdb::idx_t (*)(DeserializeContext& context,
                                 std::span<const std::string_view> fields,
                                 duckdb::Vector& vec, duckdb::idx_t offset,
                                 uint64_t* failed);
};

template<>
struct DecoderOf<ElementsSink> {
  using Type = bool (*)(DeserializeContext& context, std::string_view& data,
                        duckdb::Vector& child, duckdb::idx_t first,
                        duckdb::idx_t count);
};

template<typename Sink>
using DeserializationFunction = typename DecoderOf<Sink>::Type;

template<typename Sink>
DeserializationFunction<Sink> GetDeserialization(
  const duckdb::LogicalType& type, VarFormat format);

bool DeclaredNumericType(std::string_view data, VarFormat format, bool array,
                         duckdb::LogicalType& type);

// Field deserializers of record-like types (STRUCT/MAP), cached by
// (type identity | format bit) -- a bind decodes mixed-format params, so the
// same type can need both a text and a binary decoder set. The deserialize twin
// of serialize's TypesSerializationCache; children only ever decode into
// vectors, so the value type is fixed to VectorSink.
struct RecordDeserializers {
  irs::containers::NodeHashMap<uintptr_t,
                               std::vector<DeserializationFunction<VectorSink>>>
    fields;
};

}  // namespace irs::pg
