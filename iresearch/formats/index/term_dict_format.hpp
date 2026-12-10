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
#include <iresearch/common/serializer/read_stream.hpp>
#include <iresearch/common/serializer/write_stream.hpp>
#include <iterator>
#include <limits>
#include <span>
#include <string_view>
#include <type_traits>

#include "iresearch/formats/posting/block_codec.hpp"
#include "iresearch/index/index_features.hpp"
#include "iresearch/types.hpp"
#include "iresearch/utils/arena_allocator.hpp"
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

template<typename T>
std::span<T> ReadSpan(duckdb::ReadStream& in, ArenaAllocator& arena) {
  static_assert(std::is_trivially_copyable_v<T>);
  const auto size = in.Read<uint64_t>();
  if (size == 0) {
    return {};
  }
  const std::span<T> values = arena.Span<T>(size);
  in.ReadData(reinterpret_cast<duckdb::data_ptr_t>(values.data()),
              size * sizeof(T));
  return values;
}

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

struct TermRecord {
  std::array<byte_type, kMaxRecordBytes> bytes{};
  uint32_t size = 0;
};

class RecordOutput final : public duckdb::WriteStream {
 public:
  explicit RecordOutput(TermRecord& record) noexcept {
    SetWindow(record.bytes.data(), record.bytes.size());
  }
  RecordOutput(const RecordOutput&) = delete;
  RecordOutput& operator=(const RecordOutput&) = delete;

  uint32_t Size() const noexcept { return static_cast<uint32_t>(WindowSize()); }

 private:
  void Overflow(duckdb::const_data_ptr_t, duckdb::idx_t) final {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("term dictionary: posting record exceeds ",
                            kMaxRecordBytes, " bytes"));
  }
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

class OrdinalPrefix {
 public:
  OrdinalPrefix() = default;
  OrdinalPrefix(uint32_t ordinal, uint32_t ordinal_bytes) noexcept
    : _size{ordinal_bytes} {
    SDB_ASSERT(ordinal_bytes != 0 && ordinal_bytes <= kMaxOrdinalBytes);
    SDB_ASSERT(ordinal < OrdinalLimit(ordinal_bytes));
    absl::big_endian::Store32(_bytes.data(), ordinal);
  }

  bytes_view View() const noexcept {
    return {_bytes.data() + kMaxOrdinalBytes - _size, _size};
  }

 private:
  std::array<byte_type, kMaxOrdinalBytes> _bytes{};
  uint32_t _size = 0;
};

}  // namespace irs::term_dict
