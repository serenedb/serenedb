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

#include <absl/base/internal/endian.h>

#include <cstring>
#include <string>
#include <string_view>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/serializer/encoding_util.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "server/formats/byte_cursor.hpp"

namespace duckdb {

enum class ProtobufWireType : uint8_t {
  VARINT = 0,
  FIXED64 = 1,
  LENGTH_DELIMITED = 2,
  FIXED32 = 5,
};

[[noreturn]] inline void ThrowProtobufError(const char* what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                  ERR_MSG("Invalid Protobuf: ", what));
}

//! A message of Protocol Buffers' wire format, read field by field from bytes
//! in memory
class ProtobufReader {
  struct Errors {
    [[noreturn]] [[gnu::noinline]] [[gnu::cold]] static void Throw(
      const char* what) {
      ThrowProtobufError(what);
    }
  };

 public:
  ProtobufReader() = default;
  ProtobufReader(const char* data, idx_t size)
    : cursor(const_data_ptr_cast(data), size) {}
  explicit ProtobufReader(std::string_view data)
    : ProtobufReader(data.data(), data.size()) {}

  //! Moves to the next field; false after the last
  bool Next() {
    if (cursor.AtEnd()) {
      return false;
    }
    const auto key = ReadVarint();
    if (key >> 32 || !(key >> 3)) {
      ThrowProtobufError("a field number is out of range");
    }
    tag = static_cast<uint32_t>(key >> 3);
    wire_type = static_cast<ProtobufWireType>(key & 7);
    switch (wire_type) {
      case ProtobufWireType::VARINT:
      case ProtobufWireType::FIXED64:
      case ProtobufWireType::LENGTH_DELIMITED:
      case ProtobufWireType::FIXED32:
        return true;
      default:
        ThrowProtobufError("a field has an unknown wire type");
    }
  }

  //! Moves to the next field with a tag, skipping the others; false when there
  //! is none
  bool Next(uint32_t wanted) {
    while (Next()) {
      if (tag == wanted) {
        return true;
      }
      Skip();
    }
    return false;
  }

  uint32_t Tag() const { return tag; }
  ProtobufWireType WireType() const { return wire_type; }

  void Skip() {
    switch (wire_type) {
      case ProtobufWireType::VARINT:
        cursor.SkipVarint();
        return;
      case ProtobufWireType::FIXED64:
        Advance(8);
        return;
      case ProtobufWireType::FIXED32:
        Advance(4);
        return;
      case ProtobufWireType::LENGTH_DELIMITED:
        ReadLengthDelimited();
        return;
    }
  }

  uint64_t ReadUint64() {
    Expect(ProtobufWireType::VARINT);
    return ReadVarint();
  }
  uint32_t ReadUint32() { return static_cast<uint32_t>(ReadUint64()); }
  int64_t ReadInt64() { return static_cast<int64_t>(ReadUint64()); }
  int32_t ReadInt32() { return static_cast<int32_t>(ReadUint64()); }
  int32_t ReadEnum() { return ReadInt32(); }
  bool ReadBool() { return ReadUint64() != 0; }
  int64_t ReadSint64() { return EncodingUtil::ZigZagDecode(ReadUint64()); }
  int32_t ReadSint32() {
    return EncodingUtil::ZigZagDecode(static_cast<uint32_t>(ReadUint64()));
  }
  uint32_t ReadFixed32() {
    Expect(ProtobufWireType::FIXED32);
    return Load<uint32_t>();
  }
  int32_t ReadSfixed32() { return static_cast<int32_t>(ReadFixed32()); }
  float ReadFloat() {
    Expect(ProtobufWireType::FIXED32);
    return Load<float>();
  }
  uint64_t ReadFixed64() {
    Expect(ProtobufWireType::FIXED64);
    return Load<uint64_t>();
  }
  int64_t ReadSfixed64() { return static_cast<int64_t>(ReadFixed64()); }
  double ReadDouble() {
    Expect(ProtobufWireType::FIXED64);
    return Load<double>();
  }
  std::string_view ReadView() {
    Expect(ProtobufWireType::LENGTH_DELIMITED);
    return ReadLengthDelimited();
  }
  std::string ReadString() { return std::string(ReadView()); }
  ProtobufReader ReadMessage() { return ProtobufReader(ReadView()); }

  //! The values of a packed repeated field, decoded as they are iterated
  template<typename T, T (*DECODE)(const char*& pos, const char* end),
           idx_t WIDTH = 0>
  class Packed {
   public:
    class Iterator {
     public:
      Iterator(const char* pos, const char* end)
        : pos(pos), next(pos), end(end) {
        Decode();
      }
      T operator*() const { return value; }
      Iterator& operator++() {
        pos = next;
        Decode();
        return *this;
      }
      Iterator operator++(int) {
        auto result = *this;
        ++*this;
        return result;
      }
      bool operator==(const Iterator& other) const { return pos == other.pos; }

     private:
      void Decode() {
        if (next != end) {
          value = DECODE(next, end);
        }
      }

      const char* pos;
      const char* next;
      const char* end;
      T value{};
    };

    Packed() = default;
    Packed(const char* begin, const char* end) : first(begin), last(end) {}
    bool empty() const { return first == last; }
    idx_t size() const {
      if constexpr (WIDTH != 0) {
        return UnsafeNumericCast<idx_t>(last - first) / WIDTH;
      } else {
        idx_t count = 0;
        for (auto pos = first; pos != last; pos++) {
          count += static_cast<uint8_t>(*pos) < 0x80;
        }
        return count;
      }
    }
    Iterator begin() const { return Iterator(first, last); }
    Iterator end() const { return Iterator(last, last); }

   private:
    const char* first = nullptr;
    const char* last = nullptr;
  };

  static uint64_t DecodeVarint(const char*& pos, const char* end) {
    auto at = const_data_ptr_cast(pos);
    const auto value =
      ByteCursor<Errors>::DecodeVarint(at, const_data_ptr_cast(end));
    pos = const_char_ptr_cast(at);
    return value;
  }
  static uint32_t DecodeUint32(const char*& pos, const char* end) {
    return static_cast<uint32_t>(DecodeVarint(pos, end));
  }
  static int32_t DecodeInt32(const char*& pos, const char* end) {
    return static_cast<int32_t>(DecodeVarint(pos, end));
  }
  static int64_t DecodeSint64(const char*& pos, const char* end) {
    return EncodingUtil::ZigZagDecode(DecodeVarint(pos, end));
  }
  template<typename T>
  static T DecodeFixed(const char*& pos, const char* end) {
    if (UnsafeNumericCast<idx_t>(end - pos) < sizeof(T)) {
      ThrowProtobufError("a packed field ends inside a value");
    }
    const auto value = absl::little_endian::Load<T>(pos);
    pos += sizeof(T);
    return value;
  }

  using PackedUint64 = Packed<uint64_t, DecodeVarint>;
  using PackedUint32 = Packed<uint32_t, DecodeUint32>;
  using PackedInt32 = Packed<int32_t, DecodeInt32>;
  using PackedSint64 = Packed<int64_t, DecodeSint64>;

  Packed<uint64_t, DecodeVarint> ReadPackedUint64() {
    return PackedVarints<uint64_t, DecodeVarint>();
  }
  Packed<uint32_t, DecodeUint32> ReadPackedUint32() {
    return PackedVarints<uint32_t, DecodeUint32>();
  }
  Packed<int32_t, DecodeInt32> ReadPackedInt32() {
    return PackedVarints<int32_t, DecodeInt32>();
  }
  Packed<int64_t, DecodeSint64> ReadPackedSint64() {
    return PackedVarints<int64_t, DecodeSint64>();
  }
  Packed<uint64_t, DecodeFixed<uint64_t>, sizeof(uint64_t)>
  ReadPackedFixed64() {
    return PackedFixed<uint64_t>();
  }
  Packed<double, DecodeFixed<double>, sizeof(double)> ReadPackedDouble() {
    return PackedFixed<double>();
  }

 private:
  void Expect(ProtobufWireType type) const {
    if (wire_type != type) {
      ThrowProtobufError("a field has another wire type than its value");
    }
  }

  void Advance(idx_t size) { cursor.Advance(size); }

  template<typename T>
  T Load() {
    return cursor.ReadFixed<T>();
  }

  uint64_t ReadVarint() { return cursor.ReadVarint(); }

  std::string_view ReadLengthDelimited() {
    return cursor.ReadBytes(cursor.ReadVarint());
  }

  template<typename T, T (*DECODE)(const char*&, const char*)>
  Packed<T, DECODE> PackedVarints() {
    const auto bytes = ReadView();
    return Packed<T, DECODE>(bytes.data(), bytes.data() + bytes.size());
  }

  template<typename T>
  Packed<T, DecodeFixed<T>, sizeof(T)> PackedFixed() {
    const auto bytes = ReadView();
    if (bytes.size() % sizeof(T) != 0) {
      ThrowProtobufError("a packed field ends inside a value");
    }
    return Packed<T, DecodeFixed<T>, sizeof(T)>(bytes.data(),
                                                bytes.data() + bytes.size());
  }

  ByteCursor<Errors> cursor;
  uint32_t tag = 0;
  ProtobufWireType wire_type = ProtobufWireType::VARINT;
};

//! Appends the fields of a message to a std::string or std::vector<char>; a
//! nested message or packed field reserves the largest length prefix and moves
//! its bytes back when it is shorter, and is left out when it is empty
template<typename BUFFER>
class ProtobufWriter {
 public:
  explicit ProtobufWriter(BUFFER& buffer) : buffer(buffer) {}

  //! A nested message or packed field of the parent, its length written when it
  //! is closed
  ProtobufWriter(ProtobufWriter& parent, uint32_t tag)
    : buffer(parent.buffer), nested(true) {
    rollback = buffer.size();
    parent.AddKey(tag, ProtobufWireType::LENGTH_DELIMITED);
    start = buffer.size();
    buffer.resize(start + MAX_LENGTH_SIZE);
  }

  ProtobufWriter(const ProtobufWriter&) = delete;
  ProtobufWriter& operator=(const ProtobufWriter&) = delete;

  ~ProtobufWriter() { Close(); }

  void Close() {
    if (!nested) {
      return;
    }
    nested = false;
    const auto body = buffer.size() - start - MAX_LENGTH_SIZE;
    if (body == 0) {
      buffer.resize(rollback);
      return;
    }
    data_t prefix[MAX_LENGTH_SIZE];
    const auto prefix_size =
      EncodingUtil::EncodeUnsignedLEB128(prefix, NumericCast<uint32_t>(body));
    auto data = buffer.data() + start;
    memcpy(data, prefix, prefix_size);
    if (prefix_size != MAX_LENGTH_SIZE) {
      memmove(data + prefix_size, data + MAX_LENGTH_SIZE, body);
      buffer.resize(start + prefix_size + body);
    }
  }

  void AddUint64(uint32_t tag, uint64_t value) {
    AddKey(tag, ProtobufWireType::VARINT);
    AddVarint(value);
  }
  void AddUint32(uint32_t tag, uint32_t value) { AddUint64(tag, value); }
  void AddInt64(uint32_t tag, int64_t value) {
    AddUint64(tag, static_cast<uint64_t>(value));
  }
  void AddInt32(uint32_t tag, int32_t value) {
    AddUint64(tag, static_cast<uint64_t>(static_cast<int64_t>(value)));
  }
  void AddBool(uint32_t tag, bool value) { AddUint64(tag, value ? 1 : 0); }
  void AddSint64(uint32_t tag, int64_t value) {
    AddUint64(tag, EncodingUtil::ZigZagEncode(value));
  }
  void AddFloat(uint32_t tag, float value) {
    AddKey(tag, ProtobufWireType::FIXED32);
    AddFixed(value);
  }
  void AddDouble(uint32_t tag, double value) {
    AddKey(tag, ProtobufWireType::FIXED64);
    AddFixed(value);
  }
  void AddString(uint32_t tag, std::string_view value) {
    AddKey(tag, ProtobufWireType::LENGTH_DELIMITED);
    AddVarint(value.size());
    Append(value.data(), value.size());
  }

  template<typename ITERATOR>
  void AddPackedUint32(uint32_t tag, ITERATOR first, ITERATOR last) {
    if (first == last) {
      return;
    }
    ProtobufWriter packed(*this, tag);
    for (; first != last; ++first) {
      packed.AddElement(static_cast<uint32_t>(*first));
    }
  }

  //! A value of a packed field
  void AddElement(uint64_t value) { AddVarint(value); }

 private:
  static constexpr idx_t MAX_LENGTH_SIZE =
    EncodingUtil::MaxLEB128Size<uint32_t>();

  void AddKey(uint32_t tag, ProtobufWireType type) {
    AddVarint((static_cast<uint64_t>(tag) << 3) | static_cast<uint8_t>(type));
  }

  template<typename T>
  void AddFixed(T value) {
    value = absl::little_endian::FromHost(value);
    Append(reinterpret_cast<const char*>(&value), sizeof(value));
  }

  void Append(const char* data, idx_t size) {
    buffer.insert(buffer.end(), data, data + size);
  }

  void AddVarint(uint64_t value) {
    data_t bytes[EncodingUtil::MaxLEB128Size<uint64_t>()];
    const auto size = EncodingUtil::EncodeUnsignedLEB128(bytes, value);
    Append(const_char_ptr_cast(bytes), size);
  }

  BUFFER& buffer;
  bool nested = false;
  idx_t rollback = 0;
  idx_t start = 0;
};

}  // namespace duckdb
