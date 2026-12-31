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

#include <string_view>

#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/serializer/encoding_util.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

//! An unsigned LEB128 varint at pos in a padded buffer, whose bytes after the
//! value are readable: decoded without a bound, pos moved past it; false where
//! it is longer than ten bytes
[[gnu::always_inline]] inline bool TryReadPaddedVarint(const_data_ptr_t& pos,
                                                       uint64_t& value) {
  const auto size = EncodingUtil::TryDecodeUnsignedLEB128(
    pos, EncodingUtil::MaxLEB128Size<uint64_t>(), value);
  pos += size;
  return size != 0;
}

//! The bytes of a wire format in memory, read forward with every read checked
//! against their end. A format's reader supplies ERRORS::Throw(const char
//! *what), which reports a malformed value in that format's words; a read that
//! needs more bytes than are left also marks the cursor as run out, which tells
//! a reader that a value continues past these bytes from one that is malformed
template<typename ERRORS>
class ByteCursor {
 public:
  ByteCursor() = default;
  ByteCursor(const_data_ptr_t data, idx_t size)
    : start(data), pos(data), end(data + size) {}

  const_data_ptr_t Data() const { return start; }
  idx_t Position() const { return UnsafeNumericCast<idx_t>(pos - start); }
  idx_t Remaining() const { return UnsafeNumericCast<idx_t>(end - pos); }
  bool AtEnd() const { return pos == end; }
  bool RanOut() const { return ran_out; }

  [[gnu::always_inline]] void Require(idx_t size) {
    if (size > Remaining()) {
      RunOut("a value runs past the end of its bytes");
    }
  }

  [[gnu::always_inline]] void Advance(idx_t size) {
    Require(size);
    pos += size;
  }

  [[gnu::always_inline]] uint8_t ReadByte() {
    Require(1);
    return *pos++;
  }

  template<typename T>
  [[gnu::always_inline]] T ReadFixed() {
    Require(sizeof(T));
    const auto value = absl::little_endian::Load<T>(pos);
    pos += sizeof(T);
    return value;
  }

  //! An unsigned LEB128 varint: a byte below 0x80 is read inline, longer ones
  //! through EncodingUtil
  [[gnu::always_inline]] uint64_t ReadVarint() {
    Require(1);
    if (!(*pos & 0x80)) {
      return *pos++;
    }
    return ReadLongVarint();
  }

  [[gnu::always_inline]] void SkipVarint() { ReadVarint(); }

  //! [size] bytes, where they lie
  [[gnu::always_inline]] std::string_view ReadBytes(uint64_t size) {
    if (size > Remaining()) {
      RunOut("a value is longer than the bytes left");
    }
    std::string_view result(const_char_ptr_cast(pos), size);
    pos += size;
    return result;
  }

  //! A count of elements that take a byte each at least, checked against the
  //! bytes left
  [[gnu::always_inline]] uint64_t CheckCount(uint64_t count) {
    if (count > Remaining()) {
      RunOut("a list claims more elements than its bytes hold");
    }
    return count;
  }

  [[noreturn]] [[gnu::noinline]] [[gnu::cold]] void RunOut(const char* what) {
    ran_out = true;
    ERRORS::Throw(what);
  }

  //! An unsigned LEB128 varint in [pos, end), moving pos past it
  static uint64_t DecodeVarint(const_data_ptr_t& pos, const_data_ptr_t end) {
    uint64_t value;
    const auto size = EncodingUtil::TryDecodeUnsignedLEB128(
      pos, UnsafeNumericCast<idx_t>(end - pos), value);
    if (size == 0) {
      ERRORS::Throw(UnsafeNumericCast<idx_t>(end - pos) <
                        EncodingUtil::MaxLEB128Size<uint64_t>()
                      ? "a value runs past the end of its bytes"
                      : "a varint is longer than ten bytes");
    }
    pos += size;
    return value;
  }

 private:
  uint64_t ReadLongVarint() {
    uint64_t value;
    const auto size =
      EncodingUtil::TryDecodeUnsignedLEB128(pos, Remaining(), value);
    if (size == 0) {
      if (Remaining() < EncodingUtil::MaxLEB128Size<uint64_t>()) {
        RunOut("a value runs past the end of its bytes");
      }
      ERRORS::Throw("a varint is longer than ten bytes");
    }
    pos += size;
    return value;
  }

  const_data_ptr_t start = nullptr;
  const_data_ptr_t pos = nullptr;
  const_data_ptr_t end = nullptr;
  bool ran_out = false;
};

}  // namespace duckdb
