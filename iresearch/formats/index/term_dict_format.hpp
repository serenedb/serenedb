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

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <duckdb/common/serializer/read_stream.hpp>
#include <duckdb/common/serializer/write_stream.hpp>
#include <iterator>
#include <limits>
#include <string_view>
#include <type_traits>
#include <vector>

#include "iresearch/formats/posting/block_codec.hpp"
#include "iresearch/index/index_features.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/bytes_utils.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/string.hpp"

namespace irs::term_dict {

inline constexpr uint32_t kPage = 4096;

void WriteArray(duckdb::WriteStream& out, const auto& values) {
  using T = std::remove_cvref_t<decltype(*std::data(values))>;
  static_assert(std::is_trivially_copyable_v<T>);
  out.Write<uint64_t>(std::size(values));
  if (std::size(values) != 0) {
    out.WriteData(reinterpret_cast<duckdb::const_data_ptr_t>(std::data(values)),
                  std::size(values) * sizeof(T));
  }
}

void ReadArray(duckdb::ReadStream& in, auto& values) {
  using T = std::remove_cvref_t<decltype(*std::data(values))>;
  static_assert(std::is_trivially_copyable_v<T>);
  values.resize(in.Read<uint64_t>());
  if (std::size(values) != 0) {
    in.ReadData(reinterpret_cast<duckdb::data_ptr_t>(std::data(values)),
                std::size(values) * sizeof(T));
  }
}

inline constexpr uint64_t kUnlimitedSteps = std::numeric_limits<uint64_t>::max();

struct DeferredBuild {};

template<typename Body>
bool StepRange(size_t& cursor, size_t end, uint64_t& budget, Body&& body) {
  for (; cursor < end; ++cursor) {
    if (budget == 0) {
      return false;
    }
    --budget;
    body(cursor);
  }
  return true;
}

class ByteSpans {
 public:
  static constexpr uint64_t kUnitBytes = 16;

  template<typename T>
  void Value(const T& value) {
    static_assert(std::is_trivially_copyable_v<T>);
    const size_t at = _owned.size();
    _owned.append(reinterpret_cast<const byte_type*>(&value), sizeof(T));
    _spans.push_back({.offset = at, .size = sizeof(T), .owned = true});
  }

  void View(const void* data, size_t size) {
    if (size != 0) {
      _spans.push_back({.data = static_cast<const byte_type*>(data),
                        .size = size});
    }
  }

  void Array(const auto& values) {
    using T = std::remove_cvref_t<decltype(*std::data(values))>;
    static_assert(std::is_trivially_copyable_v<T>);
    Value<uint64_t>(std::size(values));
    View(std::data(values), std::size(values) * sizeof(T));
  }

  bool WriteTo(duckdb::WriteStream& out, uint64_t& budget) {
    for (; _span != _spans.size(); ++_span, _at = 0) {
      const auto& span = _spans[_span];
      const auto* data = span.owned ? _owned.data() + span.offset : span.data;
      while (_at != span.size) {
        if (budget == 0) {
          return false;
        }
        const uint64_t room = budget >= kUnlimitedSteps / kUnitBytes
                                ? kUnlimitedSteps
                                : budget * kUnitBytes;
        const size_t take =
          static_cast<size_t>(std::min<uint64_t>(span.size - _at, room));
        out.WriteData(data + _at, take);
        _at += take;
        budget -= std::min(budget, (take + kUnitBytes - 1) / kUnitBytes);
      }
    }
    return true;
  }

  void WriteAll(duckdb::WriteStream& out) {
    uint64_t budget = kUnlimitedSteps;
    WriteTo(out, budget);
  }

 private:
  struct Span {
    const byte_type* data = nullptr;
    size_t offset = 0;
    size_t size = 0;
    bool owned = false;
  };

  bstring _owned;
  std::vector<Span> _spans;
  size_t _span = 0;
  size_t _at = 0;
};

constexpr uint64_t PackedBytes(uint64_t count, uint32_t bits) noexcept {
  return (count * bits + 7) / 8;
}
inline uint64_t VSize(uint64_t value) noexcept {
  return bytes_io<uint64_t>::vsize(value);
}

template<typename Value>
void WritePacked(duckdb::WriteStream& out, uint64_t count, uint32_t bits,
                 Value&& value) {
  SDB_ASSERT(bits <= 64);
  if (bits == 0) {
    return;
  }
  std::array<byte_type, sizeof(uint64_t)> word;
  uint64_t pending = 0;
  uint32_t filled = 0;
  for (uint64_t i = 0; i != count; ++i) {
    const uint64_t v = value(i);
    SDB_ASSERT(static_cast<uint32_t>(std::bit_width(v)) <= bits);
    pending |= v << filled;
    filled += bits;
    if (filled >= 64) {
      absl::little_endian::Store64(word.data(), pending);
      out.WriteData(word.data(), word.size());
      filled -= 64;
      pending = filled == 0 ? 0 : v >> (bits - filled);
    }
  }
  absl::little_endian::Store64(word.data(), pending);
  out.WriteData(word.data(), (filled + 7) / 8);
}

inline constexpr uint32_t kMaxStride = 32;
inline constexpr uint32_t kSlack = block_codec::kInSlack;
inline constexpr uint32_t kNoBlock = std::numeric_limits<uint32_t>::max();

inline constexpr size_t kMaxRecordBytes = 128;

class RecordOutput final : public duckdb::WriteStream {
 public:
  RecordOutput() noexcept { Clear(); }
  RecordOutput(const RecordOutput&) = delete;
  RecordOutput& operator=(const RecordOutput&) = delete;

  bytes_view View() const noexcept { return {_bytes.data(), WindowSize()}; }
  void Clear() noexcept { SetWindow(_bytes.data(), _bytes.size()); }

 private:
  void Overflow(duckdb::const_data_ptr_t, duckdb::idx_t) final {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("term dictionary: posting record exceeds ",
                            kMaxRecordBytes, " bytes"));
  }

  std::array<byte_type, kMaxRecordBytes> _bytes;
};

inline constexpr size_t kMaxRangeLevels = 8;

constexpr uint64_t KeyedDictsOf(IndexFeatures features) noexcept {
  return IsSubsetOf(IndexFeatures::Ranges, features) ? 1 + kMaxRangeLevels : 1;
}

[[noreturn]] inline void Corrupted(std::string_view what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDEX_CORRUPTED),
                  ERR_MSG("term dictionary: bad ", what));
}

[[noreturn]] inline void Corrupted(std::string_view what, field_id id) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INDEX_CORRUPTED),
                  ERR_MSG("term dictionary: bad ", what, " of field ", id));
}

inline constexpr uint32_t kMaxOrdinalBytes = sizeof(uint32_t);

constexpr uint32_t OrdinalBytes(uint64_t keyed_dicts) noexcept {
  const uint64_t max = keyed_dicts == 0 ? 0 : keyed_dicts - 1;
  return std::max<uint32_t>(
    1, static_cast<uint32_t>((std::bit_width(max) + 7) / 8));
}

constexpr uint64_t OrdinalLimit(uint32_t ordinal_bytes) noexcept {
  return uint64_t{1} << (8 * ordinal_bytes);
}

inline void AppendOrdinal(bstring& out, uint32_t ordinal,
                          uint32_t ordinal_bytes) {
  SDB_ASSERT(ordinal_bytes != 0 && ordinal_bytes <= kMaxOrdinalBytes);
  SDB_ASSERT(ordinal < OrdinalLimit(ordinal_bytes));
  byte_type bytes[kMaxOrdinalBytes];
  absl::big_endian::Store32(bytes, ordinal);
  out.append(bytes + kMaxOrdinalBytes - ordinal_bytes, ordinal_bytes);
}

}  // namespace irs::term_dict
