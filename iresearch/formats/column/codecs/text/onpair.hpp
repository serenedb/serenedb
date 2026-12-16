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

#include <array>
#include <cstdint>
#include <cstring>
#include <iresearch/common/types/string_type.hpp>
#include <memory>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/tracked_strings.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs::codecs::text::onpair {

inline constexpr size_t kMaxToken = 16;
inline constexpr size_t kSymbolTableHeader = 8;
inline constexpr size_t kPadding = 2;
inline constexpr uint8_t kDictionaryBits = 12;

class Table {
 public:
  explicit Table(TrackedAllocator<> alloc) : _bytes{alloc}, _tokens{alloc} {}

  bool Open(std::string_view table);

  uint8_t Bits() const noexcept { return _bits; }
  uint64_t Bytes() const noexcept { return _bytes.size(); }
  uint64_t Capacity(uint64_t codes) const noexcept { return codes * kMaxToken; }

  uint64_t Decode(const uint8_t* stream, uint64_t first, uint64_t count,
                  char* out, uint64_t capacity) const {
    return Resolve<BoolAxis>(
      count * kMaxToken > capacity, [&]<bool Tail>() IRS_FORCE_INLINE {
        return Copy<Tail>(stream, first, count, out, capacity);
      });
  }

 private:
  template<bool kTail>
  uint64_t Copy(const uint8_t* stream, uint64_t first, uint64_t count,
                char* out, uint64_t capacity) const {
    const auto* tokens = _tokens.data();
    const auto* bytes = _bytes.data();
    const uint64_t bits = _bits;
    const auto mask = _mask;
    const auto limit = _count;
    uint64_t off = 0;
    auto bit = first * bits;
    const auto end = (first + count) * bits;
    if constexpr (!kTail) {
      const uint64_t batch = (64 - 7) / bits;
      const auto readable = (end + 7) / 8 + kPadding;
      while (bit + batch * bits <= end) {
        SDB_ASSERT(bit / 8 + sizeof(uint64_t) <= readable);
        uint64_t word;
        std::memcpy(&word, stream + bit / 8, sizeof(word));
        word >>= bit % 8;
        for (uint64_t k = 0; k < batch; ++k) {
          const auto code = static_cast<uint32_t>(word) & mask;
          word >>= bits;
          if (code >= limit) [[unlikely]] {
            Corrupted();
          }
          const auto token = tokens[code];
          std::memcpy(out + off, bytes + (token & 0xFFFFFF), kMaxToken);
          off += token >> 24;
        }
        bit += batch * bits;
      }
    }
    for (; bit != end; bit += bits) {
      uint32_t word = 0;
      std::memcpy(&word, stream + bit / 8, 3);
      const auto code = (word >> (bit % 8)) & mask;
      if (code >= limit) [[unlikely]] {
        Corrupted();
      }
      const auto token = tokens[code];
      const auto len = token >> 24;
      const auto* from = bytes + (token & 0xFFFFFF);
      if constexpr (kTail) {
        if (off + len > capacity) [[unlikely]] {
          Corrupted();
        }
        if (off + kMaxToken > capacity) {
          std::memcpy(out + off, from, len);
          off += len;
          continue;
        }
      }
      std::memcpy(out + off, from, kMaxToken);
      off += len;
    }
    return off;
  }

  [[noreturn]] static void Corrupted();

  TrackedScratchVector<char> _bytes;
  TrackedScratchVector<uint32_t> _tokens;
  uint32_t _count = 0;
  uint32_t _mask = 0;
  uint8_t _bits = 0;
};

class Codec {
 public:
  explicit Codec(TrackedAllocator<> alloc);

  void Train(std::span<const duckdb::string_t> entries, uint64_t raw);

  void Encode(std::span<const duckdb::string_t> entries,
              std::span<uint16_t> codes, std::span<uint32_t> counts) const;

  void Export(TrackedScratchVector<char>& table) const;

  uint8_t Bits() const noexcept { return _bits; }

 private:
  struct Match {
    uint32_t id;
    uint32_t len;
  };

  struct Chain {
    uint16_t lens;
    uint16_t ids[kMaxToken];
  };

  using Key = unsigned __int128;

  static Key KeyOf(std::string_view bytes) noexcept;

  void Reset();
  uint32_t Insert(std::string_view token);
  Match Longest(const char* rest, size_t left) const;
  void Finalize();

  static constexpr size_t kPairLengths = size_t{1} << 16;

  ArenaAllocator _arena;
  containers::TrackedFlatHashMap<duckdb::string_t, uint32_t,
                                 containers::StringKeyHash,
                                 containers::StringKeyEq>
    _ids;
  TrackedVector<uint16_t> _lengths;
  TrackedVector<duckdb::string_t> _tokens;
  TrackedVector<uint32_t> _order;
  containers::TrackedFlatHashMap<uint32_t, uint8_t> _pairs;
  TrackedVector<Key> _keys;
  TrackedVector<uint32_t> _firsts;
  TrackedVector<Chain> _chains;
  TrackedVector<uint32_t> _stack;
  uint8_t _bits = 8;
};

}  // namespace irs::codecs::text::onpair
