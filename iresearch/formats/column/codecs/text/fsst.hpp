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

#include <fsst.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iresearch/common/helper.hpp>
#include <iresearch/common/swar.hpp>
#include <iresearch/common/types/string_type.hpp>
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/bytes/byte_codec.hpp"
#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/cpu_features.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

#if defined(__x86_64__)
#include <immintrin.h>
#endif

namespace irs::codecs::text::fsst {

inline constexpr size_t kMaxExpansion = 8;
inline constexpr size_t kPrefixSlack = 31;
inline constexpr uint64_t kEncodeExpansion = 2;
inline constexpr uint64_t kEncodeSlack = 8;

inline uint8_t LeadMask(uint64_t symbol, uint32_t len) noexcept {
  return static_cast<uint8_t>(LeadByteFlags(symbol) & ((1u << len) - 1));
}

struct Fsst8 {
  static constexpr ByteCodec kCodec = ByteCodec::Fsst;
  static constexpr bool kSharedTable = false;
  static constexpr size_t kCodes = 256;

  using Encoding = duckdb_fsst_encoder_t;
  using Table = duckdb_fsst_decoder_t;
  using Exported = std::array<unsigned char, sizeof(Table)>;

  static Encoding* Create(size_t n, size_t* lengths,
                          const unsigned char** strings) {
    return duckdb_fsst_create(n, lengths, const_cast<unsigned char**>(strings),
                              0);
  }

  static void Destroy(Encoding* encoder) noexcept {
    duckdb_fsst_destroy(encoder);
  }

  static size_t Export(Encoding* encoder, Exported& table) {
    return duckdb_fsst_export(encoder, table.data());
  }

  static size_t Compress(Encoding* encoder, size_t n, size_t* lengths,
                         const unsigned char** strings, size_t capacity,
                         unsigned char* out, size_t* out_lengths,
                         unsigned char** out_strings) {
    return duckdb_fsst_compress(encoder, n, lengths,
                                const_cast<unsigned char**>(strings), capacity,
                                out, out_lengths, out_strings);
  }

  using Imported = Table;

  static bool Import(Imported& imported, std::string_view table) noexcept {
    return duckdb_fsst_import(
             &imported, reinterpret_cast<const unsigned char*>(table.data()),
             table.size()) == table.size();
  }

  static bool Import(Imported& imported, std::string_view table,
                     const ColumnSegment&, bool) noexcept {
    return Import(imported, table);
  }

  static size_t Decompress(const Imported& imported, const unsigned char* in,
                           size_t size, unsigned char* out,
                           size_t capacity) noexcept {
    return duckdb_fsst_decompress(const_cast<Table*>(&imported), size, in,
                                  capacity, out);
  }

  static size_t DecompressPrefix(const Imported& imported,
                                 const unsigned char* in, size_t size,
                                 unsigned char* out, size_t bytes) noexcept {
    return duckdb_fsst_decompress_prefix(const_cast<Table*>(&imported), size,
                                         in, bytes, out);
  }

  static size_t DecompressedSize(const Imported& imported,
                                 const unsigned char* in,
                                 size_t size) noexcept {
    size_t bytes = 0;
    return Codes(
             in, size,
             [&](uint32_t code)
               IRS_FORCE_INLINE { bytes += imported.len[code]; },
             [&](uint32_t) IRS_FORCE_INLINE { ++bytes; })
             ? bytes
             : DUCKDB_FSST_DECOMPRESS_INVALID_INPUT;
  }

  static const uint8_t* LeadMasks(const Imported& imported,
                                  std::vector<uint8_t>& masks) {
    if (masks.empty()) {
      masks.resize(kCodes);
      for (size_t code = 0; code < FSST_ESC; ++code) {
        masks[code] = LeadMask(imported.symbol[code], imported.len[code]);
      }
      masks[FSST_ESC] = 0;
    }
    return masks.data();
  }

  template<typename Visit>
  IRS_FORCE_INLINE static bool Symbols(const Imported& imported,
                                       const uint8_t* masks,
                                       const unsigned char* in, size_t size,
                                       Visit&& visit) noexcept {
    return Codes(
      in, size,
      [&](uint32_t code) IRS_FORCE_INLINE {
        visit(uint32_t{imported.len[code]}, uint32_t{masks[code]});
      },
      [&](uint32_t literal) IRS_FORCE_INLINE {
        visit(1u, uint32_t{!duckdb::Utf8Proc::IsContinuation(
                    static_cast<uint8_t>(literal))});
      });
  }

 private:
  template<typename Code, typename Literal>
  IRS_FORCE_INLINE static bool Codes(const unsigned char* in, size_t size,
                                     Code&& code, Literal&& literal) noexcept {
    size_t i = 0;
    while (i + duckdb::SwarWord::SIZE <= size) {
      const auto block = duckdb::Load<uint64_t>(in + i);
      const auto escapes = duckdb::SwarWord::ZeroBytes(~block);
      if (escapes == 0) [[likely]] {
        for (size_t k = 0; k < duckdb::SwarWord::SIZE; ++k) {
          code(in[i + k]);
        }
        i += duckdb::SwarWord::SIZE;
        continue;
      }
      const auto stop = i + duckdb::SwarWord::FirstFlagged(escapes);
      for (; i < stop; ++i) {
        code(in[i]);
      }
      i += 2;
      if (i > size) [[unlikely]] {
        return false;
      }
      literal(in[i - 1]);
    }
    for (; i < size; ++i) {
      if (in[i] == FSST_ESC) [[unlikely]] {
        if (++i == size) [[unlikely]] {
          return false;
        }
        literal(in[i]);
      } else {
        code(in[i]);
      }
    }
    return true;
  }
};

struct Encoded {
  size_t strings = 0;
  size_t bytes = 0;
};

template<typename Impl>
class Encoder {
 public:
  Encoded Encode(std::span<const duckdb::string_t> strings,
                 std::span<const uint32_t> skip, char* out, size_t capacity,
                 std::span<uint32_t> lengths) {
    SDB_ASSERT(skip.size() == strings.size());
    SDB_ASSERT(lengths.size() >= strings.size());
    const size_t n = strings.size();
    if (n == 0) {
      return {};
    }
    _in_lengths.resize(n);
    _in_ptrs.resize(n);
    for (size_t i = 0; i < n; ++i) {
      _in_lengths[i] = strings[i].GetSize() - skip[i];
      _in_ptrs[i] =
        reinterpret_cast<const unsigned char*>(strings[i].GetData() + skip[i]);
    }
    if (!_encoder) {
      _encoder.reset(Impl::Create(n, _in_lengths.data(), _in_ptrs.data()));
      SDB_ENSURE(_encoder, "fsst: cannot build a symbol table");
      _table_size = Impl::Export(_encoder.get(), _table);
    }
    _out_lengths.resize(n);
    _out_ptrs.resize(n);
    const size_t done =
      Impl::Compress(_encoder.get(), n, _in_lengths.data(), _in_ptrs.data(),
                     capacity, reinterpret_cast<unsigned char*>(out),
                     _out_lengths.data(), _out_ptrs.data());
    size_t used = 0;
    for (size_t i = 0; i < done; ++i) {
      lengths[i] = static_cast<uint32_t>(_out_lengths[i]);
      used += _out_lengths[i];
    }
    return {.strings = done, .bytes = used};
  }

  std::string_view SymbolTable() const noexcept {
    return {reinterpret_cast<const char*>(_table.data()), _table_size};
  }

 private:
  struct Free {
    void operator()(typename Impl::Encoding* encoder) const noexcept {
      Impl::Destroy(encoder);
    }
  };

  std::unique_ptr<typename Impl::Encoding, Free> _encoder;
  typename Impl::Exported _table;
  size_t _table_size = 0;
  std::vector<size_t> _in_lengths;
  std::vector<const unsigned char*> _in_ptrs;
  std::vector<size_t> _out_lengths;
  std::vector<unsigned char*> _out_ptrs;
};

template<typename Impl, ByteCodec kLeaf = Impl::kCodec>
struct SharedEncoder final : State {
  static constexpr StateId kId = FsstEncoderState(kLeaf);

  explicit SharedEncoder(ColumnDataCheckpointData&) {}

  Encoder<Impl> encoder;
};

#if defined(__x86_64__)
struct SizeLanes {
  __m512i low_a;
  __m512i low_b;
  __m512i high_a;
  __m512i high_b;
};

inline constexpr uint64_t kEscapedSize = std::numeric_limits<uint64_t>::max();

IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE inline SizeLanes LoadSizeLanes(
  const uint8_t* sizes) noexcept {
  return {_mm512_loadu_si512(sizes), _mm512_loadu_si512(sizes + 64),
          _mm512_loadu_si512(sizes + 128), _mm512_loadu_si512(sizes + 192)};
}

IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE inline uint64_t CodesSize512(
  const SizeLanes& lanes, const unsigned char* in, size_t size) noexcept {
  const auto escape = _mm512_set1_epi8(static_cast<char>(FSST_ESC));
  const auto zero = _mm512_setzero_si512();
  auto sum = zero;
  for (size_t i = 0; i < size; i += 64) {
    const auto left = size - i;
    const __mmask64 mask =
      left >= 64 ? ~__mmask64{0} : _bzhi_u64(~uint64_t{0}, left);
    const auto codes = _mm512_maskz_loadu_epi8(mask, in + i);
    if (_mm512_mask_cmpeq_epi8_mask(mask, codes, escape) != 0) [[unlikely]] {
      return kEscapedSize;
    }
    const auto low = _mm512_permutex2var_epi8(lanes.low_a, codes, lanes.low_b);
    const auto high =
      _mm512_permutex2var_epi8(lanes.high_a, codes, lanes.high_b);
    const auto sizes = _mm512_maskz_mov_epi8(
      mask, _mm512_mask_blend_epi8(_mm512_movepi8_mask(codes), low, high));
    sum = _mm512_add_epi64(sum, _mm512_sad_epu8(sizes, zero));
  }
  return static_cast<uint64_t>(_mm512_reduce_add_epi64(sum));
}

struct SizePlanes {
  std::array<uint64_t, 4> bits;
  uint64_t escapes;
};

IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE inline SizePlanes LoadSizePlanes(
  const SizeLanes& lanes, const unsigned char* in, uint64_t count) noexcept {
  const __mmask64 mask = _bzhi_u64(~uint64_t{0}, static_cast<uint32_t>(count));
  const auto codes = _mm512_maskz_loadu_epi8(mask, in);
  const auto low = _mm512_permutex2var_epi8(lanes.low_a, codes, lanes.low_b);
  const auto high = _mm512_permutex2var_epi8(lanes.high_a, codes, lanes.high_b);
  const auto sizes =
    _mm512_mask_blend_epi8(_mm512_movepi8_mask(codes), low, high);
  return {
    .bits = {_mm512_test_epi8_mask(sizes, _mm512_set1_epi8(1)),
             _mm512_test_epi8_mask(sizes, _mm512_set1_epi8(2)),
             _mm512_test_epi8_mask(sizes, _mm512_set1_epi8(4)),
             _mm512_test_epi8_mask(sizes, _mm512_set1_epi8(8))},
    .escapes = _mm512_mask_cmpeq_epi8_mask(
      mask, codes, _mm512_set1_epi8(static_cast<char>(FSST_ESC))),
  };
}

IRS_FORCE_INLINE inline uint64_t PlanesSize(const SizePlanes& planes,
                                            uint64_t range) noexcept {
  return uint64_t{
           static_cast<uint32_t>(std::popcount(planes.bits[0] & range))} +
         (uint64_t{static_cast<uint32_t>(std::popcount(planes.bits[1] & range))}
          << 1) +
         (uint64_t{static_cast<uint32_t>(std::popcount(planes.bits[2] & range))}
          << 2) +
         (uint64_t{static_cast<uint32_t>(std::popcount(planes.bits[3] & range))}
          << 3);
}
#endif

template<typename Impl>
class Decoder {
 public:
  bool Import(std::string_view table) noexcept {
    return Impl::Import(_imported, table) && FillSizes();
  }

  bool Import(std::string_view table, const ColumnSegment& segment,
              bool shared) {
    return Impl::Import(_imported, table, segment, shared) && FillSizes();
  }

  const uint8_t* Sizes() const noexcept { return _sizes.data(); }

  size_t Decode(const char* in, size_t in_length, char* out,
                size_t capacity) const noexcept {
    return Impl::Decompress(
      _imported, reinterpret_cast<const unsigned char*>(in), in_length,
      reinterpret_cast<unsigned char*>(out), capacity);
  }

  size_t DecodePrefix(const char* in, size_t in_length, char* out,
                      size_t bytes) const noexcept {
    return Impl::DecompressPrefix(
      _imported, reinterpret_cast<const unsigned char*>(in), in_length,
      reinterpret_cast<unsigned char*>(out), bytes);
  }

  IRS_FORCE_INLINE size_t DecodeHead(const char* in, size_t in_length,
                                     char* out, size_t want) const {
    const auto dec = DecodePrefix(in, in_length, out, want);
    if (dec > want + kPrefixSlack) [[unlikely]] {
      ThrowCorrupted("text", "entry is inconsistent");
    }
    return dec;
  }

  IRS_FORCE_INLINE size_t DecodedSize(const char* in, size_t in_length) const {
    const auto dec = Impl::DecompressedSize(
      _imported, reinterpret_cast<const unsigned char*>(in), in_length);
    if (dec > in_length * kMaxExpansion) [[unlikely]] {
      ThrowCorrupted("text", "entry is inconsistent");
    }
    return dec;
  }

  const uint8_t* LeadMasks() { return Impl::LeadMasks(_imported, _masks); }

  template<typename Visit>
  IRS_FORCE_INLINE bool Symbols(const char* in, size_t in_length,
                                const uint8_t* masks,
                                Visit&& visit) const noexcept {
    return in_length == 0 ||
           Impl::Symbols(_imported, masks,
                         reinterpret_cast<const unsigned char*>(in), in_length,
                         std::forward<Visit>(visit));
  }

  uint64_t Chars(const char* in, size_t in_length, const uint8_t* masks) const {
    uint64_t chars = 0;
    if (!Symbols(in, in_length, masks,
                 [&](uint32_t, uint32_t mask) IRS_FORCE_INLINE {
                   chars += std::popcount(mask);
                 })) [[unlikely]] {
      ThrowCorrupted("text", "entry is inconsistent");
    }
    return chars;
  }

 private:
  bool FillSizes() noexcept {
    if constexpr (std::is_same_v<Impl, Fsst8>) {
      std::memcpy(_sizes.data(), _imported.len, FSST_ESC);
      _sizes[FSST_ESC] = 0;
    }
    return true;
  }

  typename Impl::Imported _imported{};
  std::vector<uint8_t> _masks;
  std::array<uint8_t, Fsst8::kCodes> _sizes{};
};

}  // namespace irs::codecs::text::fsst
