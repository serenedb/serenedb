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
#include <cstdint>
#include <cstring>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/dispatch.hpp"

namespace irs::codecs::text::onpair {

inline constexpr size_t kMaxToken = 16;
inline constexpr uint64_t kHeadTokens = 4;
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
    return Resolve<BoolAxis>(count * kMaxToken > capacity,
                             [&]<bool Tail>() IRS_FORCE_INLINE {
                               [[clang::noinline]] return Copy<Tail>(
                                 stream, first, count, out, capacity);
                             });
  }

  uint64_t DecodeHead(const uint8_t* stream, uint64_t first, uint64_t count,
                      char* out, uint64_t bytes) const {
    uint64_t off = 0;
    while (count != 0 && off < bytes) {
      const auto batches = 1 + (bytes - off) / (kHeadTokens * kMaxToken);
      const auto n = std::min(count, batches * kHeadTokens);
      SDB_ASSERT(off + Capacity(n) <= bytes + Capacity(kHeadTokens));
      off += Copy<false>(stream, first, n, out + off, Capacity(n));
      first += n;
      count -= n;
    }
    return off;
  }

  uint64_t DecodedSize(const uint8_t* stream, uint64_t first,
                       uint64_t count) const {
    uint64_t size = 0;
    ForEachCode<false>(stream, first, count,
                       [&, tokens = _tokens.data()](uint32_t code)
                         IRS_FORCE_INLINE { size += tokens[code] >> 24; });
    return size;
  }

  void CountChars();

  uint64_t DecodedChars(const uint8_t* stream, uint64_t first,
                        uint64_t count) const {
    uint64_t chars = 0;
    ForEachCode<false>(stream, first, count,
                       [&, token_chars = _token_chars.data()](uint32_t code)
                         IRS_FORCE_INLINE { chars += token_chars[code]; });
    return chars;
  }

 private:
  template<bool kTail, typename Visit>
  IRS_FORCE_INLINE void ForEachCode(const uint8_t* stream, uint64_t first,
                                    uint64_t count, Visit visit) const {
    const uint64_t bits = _bits;
    const auto mask = _mask;
    const auto limit = _count;
    auto bit = first * bits;
    const auto end = (first + count) * bits;
    if constexpr (!kTail) {
      const uint64_t batch = (64 - 7) / bits;
      const auto readable = (end + 7) / 8 + kPadding;
      while (bit + batch * bits <= end) {
        SDB_ASSERT(bit / 8 + sizeof(uint64_t) <= readable);
        auto word = absl::little_endian::Load64(stream + bit / 8) >> (bit % 8);
        for (uint64_t k = 0; k < batch; ++k) {
          const auto code = static_cast<uint32_t>(word) & mask;
          word >>= bits;
          if (code >= limit) [[unlikely]] {
            Corrupted();
          }
          visit(code);
        }
        bit += batch * bits;
      }
    }
    for (; bit != end; bit += bits) {
      uint32_t word = 0;
      std::memcpy(&word, stream + bit / 8, 3);
      const auto code =
        (absl::little_endian::ToHost32(word) >> (bit % 8)) & mask;
      if (code >= limit) [[unlikely]] {
        Corrupted();
      }
      visit(code);
    }
  }

  template<bool kTail>
  uint64_t Copy(const uint8_t* stream, uint64_t first, uint64_t count,
                char* out, uint64_t capacity) const {
    const auto* tokens = _tokens.data();
    const auto* bytes = _bytes.data();
    uint64_t off = 0;
    ForEachCode<kTail>(stream, first, count,
                       [&](uint32_t code) IRS_FORCE_INLINE {
                         const auto token = tokens[code];
                         const auto len = token >> 24;
                         const auto* from = bytes + (token & 0xFFFFFF);
                         if constexpr (kTail) {
                           if (off + len > capacity) [[unlikely]] {
                             Corrupted();
                           }
                           if (off + kMaxToken > capacity) {
                             std::copy_n(from, len, out + off);
                             off += len;
                             return;
                           }
                         }
                         std::memcpy(out + off, from, kMaxToken);
                         off += len;
                       });
    return off;
  }

  [[noreturn]] static void Corrupted();

  TrackedString _bytes;
  ScratchVector<uint32_t> _tokens;
  ScratchVector<uint8_t> _token_chars;
  uint32_t _count = 0;
  uint32_t _mask = 0;
  uint8_t _bits = 0;
};

class Codec {
 public:
  Codec();

  void Train(std::span<const duckdb::string_t> entries, uint64_t raw);

  void Encode(std::span<const duckdb::string_t> entries,
              std::span<uint16_t> codes, std::span<uint32_t> counts) const;

  void Export(TrackedString& table) const;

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

  TrackedFlatHashMap<std::string, uint32_t> _ids;
  std::unique_ptr<std::array<uint16_t, 65536>> _lengths;
  TrackedVector<std::string> _tokens;
  TrackedVector<uint32_t> _order;
  TrackedFlatHashMap<uint32_t, uint8_t> _pairs;
  TrackedVector<Key> _keys;
  TrackedVector<uint32_t> _firsts;
  TrackedVector<Chain> _chains;
  TrackedVector<uint32_t> _stack;
  uint8_t _bits = 8;
};

}  // namespace irs::codecs::text::onpair
