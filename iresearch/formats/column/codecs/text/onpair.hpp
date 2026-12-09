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
#include <duckdb/common/types/string_type.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs::codecs::text::onpair {

inline constexpr size_t kMaxToken = 16;
inline constexpr size_t kSymbolTableHeader = 8;
inline constexpr size_t kPadding = 2;
inline constexpr uint8_t kDictionaryBits = 12;

class Table {
 public:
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

  uint32_t Size() const noexcept { return _count; }
  uint32_t Length(uint64_t id) const noexcept { return _tokens[id] >> 24; }

  std::string_view Token(uint64_t id) const noexcept {
    const auto token = _tokens[id];
    return {_bytes.data() + (token & 0xFFFFFF), token >> 24};
  }

  uint32_t CodeAt(const uint8_t* stream, uint64_t t) const noexcept {
    if (_bits == 16) {
      uint16_t code;
      std::memcpy(&code, stream + 2 * t, sizeof(code));
      return code;
    }
    const auto bit = t * _bits;
    uint32_t word = 0;
    std::memcpy(&word, stream + bit / 8, 3);
    return (word >> (bit % 8)) & _mask;
  }

  uint64_t DecodeIds(std::span<const uint64_t> ids, char* out) const {
    const auto* tokens = _tokens.data();
    const auto* bytes = _bytes.data();
    uint64_t off = 0;
    for (const auto id : ids) {
      if (id >= _count) [[unlikely]] {
        Corrupted();
      }
      const auto token = tokens[id];
      std::memcpy(out + off, bytes + (token & 0xFFFFFF), kMaxToken);
      off += token >> 24;
    }
    return off;
  }

  void DecodeEntries(const uint8_t* stream, std::span<const uint64_t> ends,
                     char* out, uint64_t* offsets) const {
    const auto* tokens = _tokens.data();
    const auto* bytes = _bytes.data();
    const uint64_t bits = _bits;
    uint64_t off = 0;
    offsets[0] = 0;
    if (bits == 16) {
      for (size_t e = 1; e < ends.size(); ++e) {
        for (auto t = ends[e - 1]; t < ends[e]; ++t) {
          uint16_t code;
          std::memcpy(&code, stream + 2 * t, sizeof(code));
          if (code >= _count) [[unlikely]] {
            Corrupted();
          }
          const auto token = tokens[code];
          std::memcpy(out + off, bytes + (token & 0xFFFFFF), kMaxToken);
          off += token >> 24;
        }
        offsets[e] = off;
      }
      return;
    }
    if (bits == 12) {
      for (size_t e = 1; e < ends.size(); ++e) {
        for (auto t = ends[e - 1]; t < ends[e]; ++t) {
          uint16_t word;
          std::memcpy(&word, stream + t * 3 / 2, sizeof(word));
          const uint32_t code = (word >> ((t & 1) * 4)) & 0xFFFU;
          if (code >= _count) [[unlikely]] {
            Corrupted();
          }
          const auto token = tokens[code];
          std::memcpy(out + off, bytes + (token & 0xFFFFFF), kMaxToken);
          off += token >> 24;
        }
        offsets[e] = off;
      }
      return;
    }
    for (size_t e = 1; e < ends.size(); ++e) {
      for (auto t = ends[e - 1]; t < ends[e]; ++t) {
        const auto bit = t * bits;
        uint32_t word = 0;
        std::memcpy(&word, stream + bit / 8, 3);
        const auto code = (word >> (bit % 8)) & _mask;
        if (code >= _count) [[unlikely]] {
          Corrupted();
        }
        const auto token = tokens[code];
        std::memcpy(out + off, bytes + (token & 0xFFFFFF), kMaxToken);
        off += token >> 24;
      }
      offsets[e] = off;
    }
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

  std::string _bytes;
  ScratchVector<uint32_t> _tokens;
  uint32_t _count = 0;
  uint32_t _mask = 0;
  uint8_t _bits = 0;
};

class Codec {
 public:
  Codec();

  void Train(std::span<const duckdb::string_t> entries, uint64_t raw,
             uint8_t bits = kDictionaryBits);

  void Encode(std::span<const duckdb::string_t> entries,
              std::span<uint16_t> codes, std::span<uint32_t> counts) const;

  void Export(std::string& table) const;

  void ReleaseTraining() noexcept;

  uint8_t Bits() const noexcept { return _bits; }

 private:
  struct Match {
    uint32_t id;
    uint32_t len;
  };

  static constexpr size_t kBlockKeys = 8;

  struct alignas(64) Block {
    std::array<uint64_t, kBlockKeys> hi;
    std::array<uint64_t, kBlockKeys> lo;
  };

  using Key = unsigned __int128;

  struct Token {
    uint64_t hi;
    uint64_t lo;
    uint32_t len;

    bool operator==(const Token&) const = default;

    template<typename H>
    friend H AbslHashValue(H h, const Token& token) {
      return H::combine(std::move(h), token.hi, token.lo, token.len);
    }
  };

  static Key KeyOf(std::string_view bytes) noexcept;

  void Reset();
  uint32_t Insert(Key key, uint32_t len);
  Match Longest(const char* rest, size_t left) const;
  void Finalize();
  uint32_t Resolve(uint32_t q, uint32_t len) const noexcept;

  containers::FlatHashMap<Token, uint32_t> _ids;
  std::unique_ptr<std::array<uint16_t, 65536>> _lengths;
  std::vector<uint8_t> _lens;
  std::vector<uint32_t> _order;
  containers::FlatHashMap<uint32_t, uint8_t> _pairs;
  std::vector<Key> _keys;
  std::vector<Key> _samples;
  std::vector<Block> _blocks;
  std::vector<uint16_t> _first_blocks;
  std::vector<uint16_t> _paths;
  std::vector<uint16_t> _parents;
  std::vector<uint32_t> _stack;
  uint8_t _bits = 8;
};

}  // namespace irs::codecs::text::onpair
