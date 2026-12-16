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

#include <fsst12.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iresearch/common/bitpacking.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/common/vector/vector_writer.hpp>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/bytes/byte_codec.hpp"
#include "iresearch/formats/column/codecs/codecs.hpp"
#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/formats/column/codecs/frame_meta.hpp"
#include "iresearch/formats/column/codecs/text/dictionary_scan.tpp"
#include "iresearch/formats/column/codecs/text/fsst.hpp"
#include "iresearch/formats/column/codecs/text/plain_scan.tpp"
#include "iresearch/formats/column/codecs/text/segment_rows.hpp"
#include "iresearch/formats/column/codecs/text/string_layout.hpp"
#include "iresearch/formats/column/codecs/text/string_scan.hpp"
#include "iresearch/formats/column/codecs/text/string_tuning.hpp"
#include "iresearch/formats/column/codecs/text/text_function.hpp"
#include "iresearch/formats/column/codecs/tuning.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/cpu_features.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/lower_bound.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/shared.hpp"

#if defined(__x86_64__)
#include <immintrin.h>
#endif

namespace irs::codecs::text::fsst {
namespace {

struct Fsst12 {
  static constexpr ByteCodec kCodec = ByteCodec::Fsst12;
  static constexpr bool kSharedTable = true;

  using Encoding = duckdb_fsst12_encoder_t;
  using Table = duckdb_fsst12_decoder_t;
  using Exported = std::vector<unsigned char>;

  static Encoding* Create(size_t n, size_t* lengths,
                          const unsigned char** strings) {
    return duckdb_fsst12_create(n, lengths, strings, 0);
  }

  static void Destroy(Encoding* encoder) noexcept {
    duckdb_fsst12_destroy(encoder);
  }

  static size_t Export(Encoding* encoder, Exported& table) {
    table.resize(sizeof(Table));
    return duckdb_fsst12_export(encoder, table.data());
  }

  static size_t Compress(Encoding* encoder, size_t n, size_t* lengths,
                         const unsigned char** strings, size_t capacity,
                         unsigned char* out, size_t* out_lengths,
                         unsigned char** out_strings) {
    return duckdb_fsst12_compress(encoder, n, lengths, strings, capacity, out,
                                  out_lengths, out_strings);
  }

  struct ImportedTable final : SegmentScanState {
    duckdb_fsst12_decoder_t decoder;
    mutable std::vector<uint8_t> masks;
  };

  using Imported = std::shared_ptr<const ImportedTable>;

  static bool Import(Imported& imported, std::string_view table,
                     const ColumnSegment& segment, bool shared) {
    auto* slot = shared ? segment.shared_state : nullptr;
    if (slot && slot->decoded &&
        slot->cache_id == segment.cache_slot.cache_id &&
        slot->offset == segment.shared_offset &&
        slot->size == segment.shared_size) {
      imported = std::static_pointer_cast<const ImportedTable>(slot->decoded);
      return true;
    }
    auto fresh = std::make_shared<ImportedTable>();
    if (duckdb_fsst12_import(
          &fresh->decoder, reinterpret_cast<const unsigned char*>(table.data()),
          table.size()) != table.size()) {
      return false;
    }
    imported = fresh;
    if (slot) {
      *slot = {
        .cache_id = segment.cache_slot.cache_id,
        .offset = segment.shared_offset,
        .size = segment.shared_size,
        .decoded = std::move(fresh),
      };
    }
    return true;
  }

  static size_t Decompress(const Imported& imported, const unsigned char* in,
                           size_t size, unsigned char* out,
                           size_t capacity) noexcept {
    return imported ? duckdb_fsst12_decompress(&imported->decoder, size, in,
                                               capacity, out)
                    : DUCKDB_FSST12_DECOMPRESS_INVALID_INPUT;
  }

  static size_t DecompressPrefix(const Imported& imported,
                                 const unsigned char* in, size_t size,
                                 unsigned char* out, size_t bytes) noexcept {
    return imported ? duckdb_fsst12_decompress_prefix(&imported->decoder, size,
                                                      in, bytes, out)
                    : DUCKDB_FSST12_DECOMPRESS_INVALID_INPUT;
  }

  static const uint8_t* Lengths(const Imported& imported) noexcept {
    return imported ? imported->decoder.len : nullptr;
  }

  static constexpr size_t kCodes = 4096;

  static const uint8_t* LeadMasks(const Imported& imported,
                                  std::vector<uint8_t>&) {
    if (!imported) {
      return nullptr;
    }
    auto& masks = imported->masks;
    if (masks.empty()) {
      masks.resize(kCodes);
      const auto& table = imported->decoder;
      for (size_t code = 0; code < kCodes; ++code) {
        masks[code] = LeadMask(table.symbol[code], table.len[code]);
      }
    }
    return masks.data();
  }

  template<typename Code, typename Literal>
  IRS_FORCE_INLINE static bool Codes(const unsigned char* in, size_t size,
                                     Code&& code, Literal&&) noexcept {
    size_t i = 0;
    for (; i + sizeof(uint32_t) <= size; i += 3) {
      const auto block = duckdb::Load<uint32_t>(in + i);
      code(block & 4095);
      code(block >> 12 & 4095);
    }
    uint32_t block = 0;
    switch (size - i) {
      case 0:
        return true;
      case 2:
        std::memcpy(&block, in + i, 2);
        code(block & 4095);
        return true;
      case 3:
        std::memcpy(&block, in + i, 3);
        code(block & 4095);
        code(block >> 12 & 4095);
        return true;
      default:
        return false;
    }
  }
};

}  // namespace
}  // namespace irs::codecs::text::fsst
namespace irs::codecs::text::fsst_front {
namespace {

constexpr uint64_t kChainGroupCost = 180;
constexpr uint64_t kChainMinRowBytes = 8;
constexpr uint64_t kCopyChunk = 32;
static_assert(kCopyChunk > fsst::kPrefixSlack);

IRS_FORCE_INLINE void CopyChunks(char* to, const char* from,
                                 uint64_t bytes) noexcept {
  uint64_t at = 0;
  do {
    char chunk[kCopyChunk];
    std::memcpy(chunk, from + at, kCopyChunk);
    std::memcpy(to + at, chunk, kCopyChunk);
    at += kCopyChunk;
  } while (at < bytes);
}

struct ChainEnd {
  uint32_t entry;
  uint64_t written;
  uint64_t enc_off;
  uint64_t prev_len;
};

uint64_t ChainCapacity(PackedReader& lengths, PackedReader& lcps,
                       uint32_t first, uint32_t end) {
  uint64_t capacity = 0;
  for (auto e = first; e < end; ++e) {
    capacity += (e == first ? 0 : lcps.At(e)) +
                uint64_t{lengths.At(e)} * fsst::kMaxExpansion;
  }
  return capacity;
}

template<typename Impl>
uint64_t DecodeSuffix(const fsst::Decoder<Impl>& fsst, const char* in,
                      uint64_t enc, uint64_t lcp, std::string& buf) {
  const auto room = enc * fsst::kMaxExpansion;
  auto* at = Reserve(buf, lcp + room + kCopyChunk) + lcp;
  const auto dec = enc == 0 ? 0 : fsst.DecodePrefix(in, enc, at, room);
  if (dec > room) [[unlikely]] {
    ThrowCorrupted("text", "entry is inconsistent");
  }
  return lcp + dec;
}

template<typename Impl>
uint64_t DecodeShared(const fsst::Decoder<Impl>& fsst, const char* in,
                      uint64_t enc, uint64_t lcp, uint64_t shared, char* out) {
  SDB_ASSERT(lcp < shared);
  const auto bytes = shared - lcp;
  const auto dec = fsst.DecodePrefix(in, enc, out + lcp, bytes);
  if (dec < bytes || dec - bytes > fsst::kPrefixSlack) [[unlikely]] {
    ThrowCorrupted("text", "front coding is inconsistent");
  }
  return lcp + dec;
}

template<typename Impl, typename Visit>
ChainEnd WalkChain(const fsst::Decoder<Impl>& fsst, const char* in,
                   PackedReader& lengths, PackedReader& lcps, ChainEnd from,
                   uint32_t end, uint64_t enc_end, char* out, uint64_t capacity,
                   Visit&& visit) {
  uint64_t off = from.written;
  uint64_t prev_len = from.prev_len;
  uint64_t prev_off = off - prev_len;
  uint64_t enc_off = from.enc_off;
  for (auto e = from.entry; e < end; ++e) {
    const uint64_t lcp = lcps.At(e);
    const uint64_t enc = lengths.At(e);
    if ((lcp | enc) == 0) {
      visit(e, std::string_view{out + off, 0});
      prev_off = off;
      prev_len = 0;
      continue;
    }
    if (!(lcp <= prev_len && enc_off + enc <= enc_end && off + lcp <= capacity))
      [[unlikely]] {
      ThrowCorrupted("text", "front coding is inconsistent");
    }
    const auto room = capacity - (off + lcp);
    size_t dec = 0;
    if (enc * fsst::kMaxExpansion + kCopyChunk <= room) {
      CopyChunks(out + off, out + prev_off, lcp);
      if (enc != 0) {
        dec = fsst.DecodePrefix(in + enc_off, enc, out + off + lcp, room);
      }
    } else {
      if (lcp != 0) {
        std::memcpy(out + off, out + prev_off, lcp);
      }
      if (enc != 0) {
        dec = fsst.Decode(in + enc_off, enc, out + off + lcp, room);
      }
    }
    if (dec > room) [[unlikely]] {
      ThrowCorrupted("text", "entry is inconsistent");
    }
    const std::string_view value{out + off, lcp + dec};
    visit(e, value);
    prev_off = off;
    prev_len = value.size();
    off += value.size();
    enc_off += enc;
  }
  return {
    .entry = end, .written = off, .enc_off = enc_off, .prev_len = prev_len};
}

IRS_FORCE_INLINE void CheckChain(uint64_t lcp, uint64_t prev_len,
                                 uint64_t entry_end, uint64_t enc_end) {
  if (!(lcp <= prev_len && entry_end <= enc_end)) [[unlikely]] {
    ThrowCorrupted("text", "front coding is inconsistent");
  }
}

template<typename Impl, typename Visit>
uint32_t WalkInPlace(const fsst::Decoder<Impl>& fsst, const char* in,
                     PackedReader& lengths, PackedReader& lcps, uint32_t first,
                     uint32_t end, uint64_t enc_off, uint64_t enc_end,
                     std::string& buf, Visit&& visit) {
  uint64_t len = 0;
  for (auto e = first; e < end; ++e) {
    const uint64_t lcp = e == first ? 0 : lcps.At(e);
    const uint64_t enc = lengths.At(e);
    CheckChain(lcp, len, enc_off + enc, enc_end);
    len = DecodeSuffix(fsst, in + enc_off, enc, lcp, buf);
    if (!visit(e, std::string_view{buf.data(), len})) {
      return e;
    }
    enc_off += enc;
  }
  return end;
}

#if defined(__x86_64__)
struct SizeLanes {
  __m512i low_a;
  __m512i low_b;
  __m512i high_a;
  __m512i high_b;

  IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE __m512i
  Of(__m512i codes) const noexcept {
    return _mm512_mask_blend_epi8(
      _mm512_movepi8_mask(codes), _mm512_permutex2var_epi8(low_a, codes, low_b),
      _mm512_permutex2var_epi8(high_a, codes, high_b));
  }
};

inline constexpr uint64_t kEscapedSize = std::numeric_limits<uint64_t>::max();

IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE SizeLanes
LoadSizeLanes(const uint8_t* sizes) noexcept {
  return {_mm512_loadu_si512(sizes), _mm512_loadu_si512(sizes + 64),
          _mm512_loadu_si512(sizes + 128),
          _mm512_maskz_loadu_epi8(~__mmask64{0} >> 1, sizes + 192)};
}

IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE uint64_t CodesSize512(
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
    sum = _mm512_add_epi64(
      sum, _mm512_sad_epu8(_mm512_maskz_mov_epi8(mask, lanes.Of(codes)), zero));
  }
  return static_cast<uint64_t>(_mm512_reduce_add_epi64(sum));
}

struct SizePlanes {
  std::array<uint64_t, 4> bits;
  uint64_t escapes;
};

IRS_TARGET_AVX512_VBMI2 IRS_FORCE_INLINE SizePlanes LoadSizePlanes(
  const SizeLanes& lanes, const unsigned char* in, uint64_t count) noexcept {
  const __mmask64 mask = _bzhi_u64(~uint64_t{0}, static_cast<uint32_t>(count));
  const auto codes = _mm512_maskz_loadu_epi8(mask, in);
  const auto sizes = lanes.Of(codes);
  return {
    .bits = {_mm512_test_epi8_mask(sizes, _mm512_set1_epi8(1)),
             _mm512_test_epi8_mask(sizes, _mm512_set1_epi8(2)),
             _mm512_test_epi8_mask(sizes, _mm512_set1_epi8(4)),
             _mm512_test_epi8_mask(sizes, _mm512_set1_epi8(8))},
    .escapes = _mm512_mask_cmpeq_epi8_mask(
      mask, codes, _mm512_set1_epi8(static_cast<char>(FSST_ESC))),
  };
}

IRS_FORCE_INLINE uint64_t PlanesSize(const SizePlanes& planes,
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

template<typename Visit>
IRS_TARGET_AVX512_VBMI2 IRS_NO_INLINE uint64_t ChainSizes512(
  const fsst::Decoder<fsst::Fsst8>& decoder, const char* in,
  PackedReader& lengths, PackedReader& lcps, uint32_t first, uint32_t end,
  uint64_t enc_off, uint64_t enc_end, uint64_t prev_len, Visit& visit) {
  constexpr uint64_t kWindow = 64;
  const auto lanes = LoadSizeLanes(decoder.Lengths());
  const auto* codes = reinterpret_cast<const unsigned char*>(in);
  SizePlanes planes{};
  uint64_t base = 0;
  uint64_t covered = 0;
  for (uint64_t e = first; e < end;) {
    const auto group = e / kGroup;
    lcps.Load(group);
    lengths.Load(group);
    const auto stop = std::min<uint64_t>(end, (group + 1) * kGroup);
    for (; e < stop; ++e) {
      const uint64_t lcp = lcps.values[e % kGroup];
      const uint64_t enc = lengths.values[e % kGroup];
      CheckChain(lcp, prev_len, enc_off + enc, enc_end);
      uint64_t size = 0;
      if (enc > kWindow) [[unlikely]] {
        size = CodesSize512(lanes, codes + enc_off, enc);
        if (size == kEscapedSize) [[unlikely]] {
          size = decoder.DecodedSize(in + enc_off, enc);
        }
      } else if (enc != 0) {
        if (enc_off + enc > covered) {
          base = enc_off;
          covered = base + std::min(enc_end - base, kWindow);
          planes = LoadSizePlanes(lanes, codes + base, covered - base);
        }
        const auto lo = enc_off - base;
        const uint64_t range =
          _bzhi_u64(~uint64_t{0}, static_cast<uint32_t>(lo + enc)) &
          (~uint64_t{0} << lo);
        size = (planes.escapes & range) == 0
                 ? PlanesSize(planes, range)
                 : decoder.DecodedSize(in + enc_off, enc);
      }
      prev_len = lcp + size;
      visit(static_cast<uint32_t>(e), prev_len);
      enc_off += enc;
    }
  }
  return enc_off;
}
#endif

template<typename Impl, typename Visit>
uint64_t ChainSizes(const fsst::Decoder<Impl>& fsst, const char* in,
                    PackedReader& lengths, PackedReader& lcps, uint32_t first,
                    uint32_t end, uint64_t enc_off, uint64_t enc_end,
                    uint64_t prev_len, Visit&& visit) {
#if defined(__x86_64__)
  if constexpr (std::is_same_v<Impl, fsst::Fsst8>) {
    if (HasAvx512Vbmi2()) {
      return ChainSizes512(fsst, in, lengths, lcps, first, end, enc_off,
                           enc_end, prev_len, visit);
    }
  }
#endif
  for (uint64_t e = first; e < end;) {
    const auto group = e / kGroup;
    lcps.Load(group);
    lengths.Load(group);
    const auto stop = std::min<uint64_t>(end, (group + 1) * kGroup);
    for (; e < stop; ++e) {
      const uint64_t lcp = lcps.values[e % kGroup];
      const uint64_t enc = lengths.values[e % kGroup];
      CheckChain(lcp, prev_len, enc_off + enc, enc_end);
      prev_len = lcp + fsst.DecodedSize(in + enc_off, enc);
      visit(static_cast<uint32_t>(e), prev_len);
      enc_off += enc;
    }
  }
  return enc_off;
}

class LeadBits {
 public:
  class Cursor {
   public:
    IRS_FORCE_INLINE Cursor(uint64_t* words, uint32_t* counts,
                            uint64_t lcp) noexcept
      : _words{words},
        _counts{counts},
        _word{static_cast<uint32_t>(lcp / 64)},
        _shift{static_cast<uint32_t>(lcp % 64)},
        _cur{_shift == 0 ? 0 : words[_word] & (~uint64_t{0} >> (64 - _shift))} {
    }

    IRS_FORCE_INLINE uint64_t Chars() const noexcept {
      return _counts[_word] + std::popcount(_cur);
    }

    IRS_FORCE_INLINE uint64_t Size() const noexcept {
      return uint64_t{_word} * 64 + _shift;
    }

    IRS_FORCE_INLINE void Append(uint32_t len, uint64_t mask) noexcept {
      const auto shift = _shift;
      _cur |= mask << shift;
      const auto next = shift + len;
      if (next < 64) [[likely]] {
        _shift = next;
        return;
      }
      _words[_word] = _cur;
      _counts[_word + 1] = _counts[_word] + std::popcount(_cur);
      ++_word;
      _cur = next == 64 ? 0 : mask >> (64 - shift);
      _shift = next - 64;
    }

    IRS_FORCE_INLINE void Finish() const noexcept { _words[_word] = _cur; }

   private:
    uint64_t* _words;
    uint32_t* _counts;
    uint32_t _word;
    uint32_t _shift;
    uint64_t _cur;
  };

  void Reserve(uint64_t bytes) {
    const auto words = bytes / 64 + 2;
    if (words > _words.size()) {
      _words.resize(words);
      _counts.resize(words + 1);
    }
  }

  IRS_FORCE_INLINE Cursor Share(uint64_t lcp) noexcept {
    return {_words.data(), _counts.data(), lcp};
  }

 private:
  ScratchVector<uint64_t> _words;
  std::vector<uint32_t> _counts;
};

template<typename Impl, typename Visit>
void ChainChars(const fsst::Decoder<Impl>& fsst, const uint8_t* masks,
                const char* in, PackedReader& lengths, PackedReader& lcps,
                uint32_t restart, uint32_t first, uint32_t end,
                uint64_t enc_off, uint64_t enc_end, LeadBits& bits,
                Visit&& visit) {
  uint64_t prev_len = 0;
  for (auto e = restart; e < end; ++e) {
    const uint64_t lcp = e == restart ? 0 : lcps.At(e);
    const uint64_t enc = lengths.At(e);
    CheckChain(lcp, prev_len, enc_off + enc, enc_end);
    bits.Reserve(lcp + enc * fsst::kMaxExpansion);
    auto cursor = bits.Share(lcp);
    if (!fsst.Symbols(in + enc_off, enc, masks,
                      [&](uint32_t n, uint32_t mask) IRS_FORCE_INLINE {
                        cursor.Append(n, mask);
                      })) [[unlikely]] {
      ThrowCorrupted("text", "entry is inconsistent");
    }
    cursor.Finish();
    if (e >= first) {
      visit(e, cursor.Chars());
    }
    prev_len = cursor.Size();
    enc_off += enc;
  }
}

template<typename Impl, typename Visit>
void ChainPrefixes(const fsst::Decoder<Impl>& fsst, const char* in,
                   PackedReader& lengths, PackedReader& lcps, uint32_t restart,
                   uint32_t first, uint32_t end, uint64_t enc_off,
                   uint64_t enc_end, uint64_t limit, char* out, Visit& visit) {
  constexpr auto kUnknown = std::numeric_limits<uint64_t>::max();
  const auto bound = std::min(visit.Bound(), limit);
  uint64_t prev_len = 0;
  uint64_t valid = 0;
  if (first != restart) {
    std::array<uint64_t, kChainRestart> keep;
    uint64_t shared = std::min<uint64_t>(lcps.At(first), bound);
    for (auto e = first; e-- != restart;) {
      keep[e - restart] = shared;
      shared = e == restart ? 0 : std::min<uint64_t>(shared, lcps.At(e));
    }
    for (auto e = restart; e < first; ++e) {
      const uint64_t lcp = e == restart ? 0 : lcps.At(e);
      const uint64_t enc = lengths.At(e);
      CheckChain(lcp, prev_len, enc_off + enc, enc_end);
      const auto want = keep[e - restart];
      prev_len = enc == 0 ? lcp : kUnknown;
      if (want > lcp && enc != 0) {
        const auto dec =
          fsst.DecodeHead(in + enc_off, enc, out + lcp, want - lcp);
        prev_len = dec < want - lcp ? lcp + dec : kUnknown;
      }
      enc_off += enc;
    }
    valid = keep[first - 1 - restart];
  }
  uint64_t need = kUnknown;
  for (auto e = first; e < end; ++e) {
    const uint64_t lcp = e == restart ? 0 : lcps.At(e);
    const uint64_t enc = lengths.At(e);
    CheckChain(lcp, prev_len, enc_off + enc, enc_end);
    if (e != first && lcp >= need) {
      visit.Same(e);
      valid = std::min(valid, lcp);
      prev_len = kUnknown;
      enc_off += enc;
      continue;
    }
    std::string_view value{out, std::min(lcp, valid)};
    bool whole = (enc == 0 && value.size() == lcp) || value.size() >= limit;
    need =
      visit.Entry(e, value, whole, limit, [&](uint64_t want) IRS_FORCE_INLINE {
        SDB_ASSERT(value.size() >= lcp);
        const auto dec =
          fsst.DecodeHead(in + enc_off, enc, out + lcp, want - lcp);
        value = {out, lcp + dec};
        whole = dec < want - lcp || value.size() >= limit;
      });
    valid = value.size();
    prev_len = whole ? value.size() : kUnknown;
    enc_off += enc;
  }
}

struct ChainTail {
  const char* in;
  uint64_t enc;
  uint64_t lcp;
};

template<typename Impl>
ChainTail DecodeChainHeads(const fsst::Decoder<Impl>& fsst, const char* in,
                           PackedReader& lengths, PackedReader& lcps,
                           uint32_t restart, uint32_t entry, uint64_t enc_off,
                           uint64_t enc_end, std::string& buf,
                           uint64_t& walked) {
  const uint32_t n = entry - restart + 1;
  SDB_ASSERT(n <= kChainRestart);
  std::array<uint64_t, kChainRestart + 1> off;
  std::array<uint32_t, kChainRestart> lcp;
  std::array<uint32_t, kChainRestart> enc;
  lengths.Read(restart, n, enc.data());
  off[0] = enc_off;
  for (uint32_t i = 0; i < n; ++i) {
    off[i + 1] = off[i] + enc[i];
  }
  if (off[n] > enc_end) [[unlikely]] {
    ThrowCorrupted("text", "front coding is inconsistent");
  }
  ++walked;
  if (n == 1 || lcps.At(entry) == 0) {
    return {.in = in + off[n - 1], .enc = enc[n - 1], .lcp = 0};
  }
  lcps.Read(restart, n, lcp.data());
  lcp[0] = 0;
  std::array<uint32_t, kChainRestart> used;
  uint32_t count = 0;
  uint64_t need = std::numeric_limits<uint64_t>::max();
  for (uint32_t i = n; need != 0;) {
    SDB_ASSERT(i != 0);
    --i;
    if (lcp[i] < need) {
      used[count++] = i;
      need = lcp[i];
    }
  }
  uint64_t len = 0;
  while (count > 1) {
    const auto i = used[--count];
    const uint64_t shared = lcp[used[count - 1]];
    SDB_ASSERT(lcp[i] <= len);
    len = DecodeShared(fsst, in + off[i], off[i + 1] - off[i], lcp[i], shared,
                       Reserve(buf, shared + fsst::kPrefixSlack));
    ++walked;
  }
  SDB_ASSERT(lcp[n - 1] <= len);
  return {.in = in + off[n - 1], .enc = enc[n - 1], .lcp = lcp[n - 1]};
}

template<typename Impl>
void ImportSymbols(fsst::Decoder<Impl>& decoder, const ColumnSegment& segment,
                   const Header& h, duckdb::const_data_ptr_t base,
                   std::string& copy) {
  const auto table = SymbolTable(segment, h, base, copy);
  if (table.empty()) {
    return;
  }
  SDB_ASSERT(h.symtab_size != 0 || segment.shared_size != 0);
  if (!decoder.Import(table, segment, h.symtab_size == 0)) [[unlikely]] {
    ThrowCorrupted("text", "symbol table is inconsistent");
  }
}

template<typename Impl>
struct Fetch;

template<typename Impl>
struct Scan {
  static constexpr ByteCodec kCodec = Impl::kCodec;
  static constexpr bool kStoredSizes = false;
  static constexpr bool kWalksGroups = true;
  static constexpr bool kPrefixedEntries = true;
  using Fetch = fsst_front::Fetch<Impl>;

  template<typename Frames>
  Scan(const ColumnSegment& segment, const Frames& s) {
    ImportSymbols(decoder, segment, s.header, s.base, probe);
    groups.Reset(s);
    group_decoded.assign(groups.Count(), 0);
  }

  static ChainEnd FrameStart(const auto& m) noexcept {
    return {.entry = m.first_entry,
            .written = 0,
            .enc_off = m.comp_off,
            .prev_len = 0};
  }

  template<typename Frames>
  ChainEnd FrameChain(const Frames& s, uint32_t f) const noexcept {
    return prefixes.empty() ? FrameStart(s.frames[f]) : prefixes[f];
  }

  template<typename Frames>
  ChainEnd Advance(Frames& s, uint32_t f, uint32_t end, char* out) {
    const auto& m = s.frames[f];
    return WalkChain(decoder, s.Data(), s.length_reader, s.prefix_reader,
                     FrameChain(s, f), end, CompEnd(m), out, m.raw_len,
                     [&](uint32_t e, std::string_view v) { s.Keep(e, v); });
  }

  template<typename Frames>
  void DecodeFrame(Frames& s, uint32_t f, char* out) {
    const auto& m = s.frames[f];
    const auto chain = Advance(s, f, s.FrameEnd(f), out);
    if (chain.written != m.raw_len || chain.enc_off != CompEnd(m))
      [[unlikely]] {
      ThrowCorrupted("text", "frame is inconsistent");
    }
  }

  template<typename Frames>
  void DecodeSpan(Frames& s, uint32_t f, uint32_t lo, uint32_t hi) {
    SDB_ASSERT(!s.decoded[f] && lo < hi);
    const auto prefix = FrameChain(s, f).entry;
    if (lo > prefix) {
      DecodeDetached(s, f, lo, hi);
      return;
    }
    if (hi == s.FrameEnd(f)) {
      s.DecodeFrame(f);
      return;
    }
    if (prefixes.empty()) {
      prefixes.resize(s.frames.size());
      for (uint32_t i = 0; i < s.frames.size(); ++i) {
        prefixes[i] = FrameStart(s.frames[i]);
      }
    }
    prefixes[f] = Advance(s, f, std::max(hi, prefix), s.FrameOut(f));
  }

  template<typename Frames>
  void DecodeDetached(Frames& s, uint32_t f, uint32_t lo, uint32_t hi) {
    const auto& m = s.frames[f];
    DecodeGroups(s, f, (lo - m.first_entry) / kChainRestart, hi, CompEnd(m),
                 m.raw_len);
  }

  template<typename Frames>
  void DecodeGroups(Frames& s, uint32_t f, uint32_t g, uint32_t end,
                    uint64_t enc_end, uint64_t capacity) {
    const auto& m = s.frames[f];
    auto& arena = duckdb::StringVector::GetStringAllocator(s.dictionary->data);
    auto* out = duckdb::char_ptr_cast(arena.Allocate(capacity));
    const auto chain =
      WalkChain(decoder, s.Data(), s.length_reader, s.prefix_reader,
                {.entry = m.first_entry + g * kChainRestart,
                 .written = 0,
                 .enc_off = groups.Offset(s.length_reader, m, f, g),
                 .prev_len = 0},
                end, enc_end, out, capacity,
                [&](uint32_t e, std::string_view v) { s.Keep(e, v); });
    arena.ShrinkHead(capacity - chain.written);
    group_heap_bytes += chain.written;
    const auto done = end == s.FrameEnd(f)
                        ? groups.Groups(f)
                        : (end - m.first_entry) / kChainRestart;
    for (auto k = g; k < done; ++k) {
      group_decoded[groups.Base(f) + k] = 1;
    }
  }

  template<typename Frames>
  void EnsureEntry(Frames& s, uint32_t e, uint32_t f) {
    const auto g = (e - s.frames[f].first_entry) / kChainRestart;
    if (!group_decoded[groups.Base(f) + g]) {
      DecodeGroup(s, f, g);
    }
  }

  template<typename Frames>
  void EnsureRow(Frames& s, uint32_t e, uint32_t f) {
    const auto at = e - s.frames[f].first_entry;
    EnsureRows(s, f, at / kChainRestart, uint32_t{1} << at % kChainRestart);
  }

  template<typename Frames>
  void DecodeInto(Frames& s, duckdb::Vector& result,
                  duckdb::idx_t result_offset, uint32_t first, uint32_t end) {
    SDB_ASSERT(first < end);
    const auto head = s.FrameOf(first);
    auto last = head;
    uint64_t capacity = s.frames[head].raw_len;
    while (s.FrameEnd(last) < end) {
      ++last;
      capacity += s.frames[last].raw_len;
    }
    auto& arena = duckdb::StringVector::GetStringAllocator(result);
    auto* out = duckdb::char_ptr_cast(arena.Allocate(capacity));
    auto writer = duckdb::FlatVector::Writer<duckdb::string_t>(
      result, end - first, result_offset);
    const auto visit = [&](uint32_t e, std::string_view v) IRS_FORCE_INLINE {
      if (e >= first) {
        writer.WriteStringRef(v);
      }
    };
    const auto g = (first - s.frames[head].first_entry) / kChainRestart;
    uint64_t written = 0;
    for (auto f = head; f <= last; ++f) {
      const auto& m = s.frames[f];
      const auto frame_end = s.FrameEnd(f);
      const auto from =
        f == head ? m.first_entry + g * kChainRestart : m.first_entry;
      const auto to = std::min(end, frame_end);
      const uint64_t enc_end = CompEnd(m);
      const auto chain = WalkChain(
        decoder, s.Data(), s.length_reader, s.prefix_reader,
        {.entry = from,
         .written = written,
         .enc_off =
           f == head ? groups.Offset(s.length_reader, m, f, g) : m.comp_off,
         .prev_len = 0},
        to, enc_end, out, capacity, visit);
      if (from == m.first_entry && to == frame_end &&
          (chain.written - written != m.raw_len || chain.enc_off != enc_end))
        [[unlikely]] {
        ThrowCorrupted("text", "frame is inconsistent");
      }
      written = chain.written;
    }
    arena.ShrinkHead(capacity - written);
  }

  template<typename Frames, typename Entry>
  void Select(Frames& s, duckdb::Vector& result, duckdb::idx_t result_offset,
              duckdb::idx_t count, Entry entry_at, uint32_t window_first,
              uint32_t window_end) {
    auto writer = duckdb::FlatVector::Writer<duckdb::string_t>(result, count,
                                                               result_offset);
    if (SelectRows(s, count, entry_at, window_first, window_end,
                   duckdb::StringVector::GetStringAllocator(result),
                   [&](auto value)
                     IRS_FORCE_INLINE { writer.WriteStringRef(value); })) {
      s.ReferenceHeap(result);
    }
  }

  template<typename Frames, typename Entry>
  void SelectCharLengths(Frames& s, int64_t* out, duckdb::idx_t count,
                         Entry entry_at, uint32_t window_first,
                         uint32_t window_end) {
    SelectRows(s, count, entry_at, window_first, window_end, counted,
               [&](auto value) IRS_FORCE_INLINE {
                 *out++ = Output<ColumnOutput::Utf8Length>::Of(value);
               });
  }

  template<typename Frames, typename Entry, typename Out, typename Visit>
  IRS_FORCE_INLINE bool SelectRows(Frames& s, duckdb::idx_t count,
                                   Entry entry_at, uint32_t window_first,
                                   uint32_t window_end, Out& buffer,
                                   Visit&& visit) {
    bool referenced = false;
    auto f = group_frame;
    for (duckdb::idx_t i = 0; i < count;) {
      const auto e = static_cast<uint32_t>(entry_at(i));
      SDB_ASSERT(f == kNoFrame || e >= s.frames[f].first_entry);
      if (f == kNoFrame || e >= s.FrameEnd(f)) {
        f = s.FrameOf(e);
        if (f + 1 < s.frames.size()) {
          const auto* next = s.Data() + s.frames[f + 1].comp_off;
          __builtin_prefetch(next);
          __builtin_prefetch(next + 64);
        }
      }
      const auto first = s.frames[f].first_entry;
      const auto end = s.FrameEnd(f);
      auto last = (e - first) / kChainRestart;
      uint64_t touched = 1;
      auto j = i + 1;
      for (; j < count; ++j) {
        const auto next = static_cast<uint32_t>(entry_at(j));
        SDB_ASSERT(next >= first);
        if (next >= end) {
          break;
        }
        const auto group = (next - first) / kChainRestart;
        touched += group != last;
        last = group;
      }
      if (!s.decoded[f]) {
        const auto lo = std::max(window_first, first);
        const auto hi = std::min(window_end, end);
        SDB_ASSERT(lo < hi);
        const uint64_t range =
          (hi - 1 - first) / kChainRestart - (lo - first) / kChainRestart + 1;
        const uint64_t entry_bytes = std::max<uint64_t>(
          s.frames[f].raw_len / (end - first), kChainMinRowBytes);
        const uint64_t total =
          (end - first + kChainRestart - 1) / kChainRestart;
        if ((touched * kChainRestart <= kSparseRows && range < total) ||
            (j - i) * entry_bytes + touched * kChainGroupCost <=
              range * kChainRestart * entry_bytes) {
          while (i < j) {
            const auto group =
              (static_cast<uint32_t>(entry_at(i)) - first) / kChainRestart;
            uint32_t rows = 0;
            for (; i < j; ++i) {
              const auto at = static_cast<uint32_t>(entry_at(i)) - first;
              if (at / kChainRestart != group) {
                break;
              }
              rows |= uint32_t{1} << at % kChainRestart;
            }
            DecodeRows(s, f, group, rows, 0, buffer,
                       [&](uint32_t, std::string_view v)
                         IRS_FORCE_INLINE { visit(v); });
          }
          continue;
        }
        DecodeSpan(s, f, lo, hi);
      }
      referenced = true;
      for (; i < j; ++i) {
        visit(s.values[entry_at(i)]);
      }
    }
    group_frame = f;
    return referenced;
  }

  template<typename Frames>
  void EnsureRows(Frames& s, uint32_t f, uint32_t g, uint32_t rows) {
    const auto index = groups.Base(f) + g;
    if (group_decoded[index]) {
      return;
    }
    if (group_rows.empty()) {
      group_rows.assign(groups.Count(), 0);
    }
    const uint32_t kept = group_rows[index];
    rows &= ~kept;
    if (rows == 0) {
      return;
    }
    const auto restart = s.frames[f].first_entry + g * kChainRestart;
    DecodeRows(s, f, g, rows, kept,
               duckdb::StringVector::GetStringAllocator(s.dictionary->data),
               [&](uint32_t row, std::string_view v) {
                 s.Keep(restart + row, v);
                 group_heap_bytes += v.size();
               });
    group_rows[index] = static_cast<uint16_t>(kept | rows);
  }

  template<typename Frames, typename Out, typename Visit>
  IRS_FORCE_INLINE void DecodeRows(Frames& s, uint32_t f, uint32_t g,
                                   uint32_t rows, uint32_t kept, Out& buffer,
                                   Visit&& visit) {
    const auto restart = s.frames[f].first_entry + g * kChainRestart;
    const uint32_t n = std::bit_width(rows);
    SDB_ASSERT(n != 0 && n <= kChainRestart && restart + n <= s.FrameEnd(f));
    std::array<uint64_t, kChainRestart + 1> off;
    std::array<uint32_t, kChainRestart> lcp;
    std::array<uint32_t, kChainRestart> enc;
    s.prefix_reader.Read(restart, n, lcp.data());
    s.length_reader.Read(restart, n, enc.data());
    lcp[0] = 0;
    off[0] = groups.Offset(s.length_reader, s.frames[f], f, g);
    for (uint32_t i = 0; i < n; ++i) {
      off[i + 1] = off[i] + enc[i];
    }
    if (off[n] > s.header.data_size) [[unlikely]] {
      ThrowCorrupted("text", "front coding is inconsistent");
    }
    std::array<uint32_t, kChainRestart> shared;
    uint32_t whole = 0;
    uint32_t heads = 0;
    uint32_t sources = 0;
    uint64_t need = 0;
    uint64_t capacity = 0;
    for (uint32_t i = n; i-- > 0;) {
      if (need == 0) {
        const uint32_t below = rows & ((uint32_t{2} << i) - 1);
        if (below == 0) {
          break;
        }
        i = static_cast<uint32_t>(std::bit_width(below)) - 1;
      }
      const uint32_t row = rows >> i & 1;
      const uint32_t wanted = row | uint32_t{lcp[i] < need};
      const uint32_t source = wanted & (kept >> i);
      const uint32_t decode = wanted ^ source;
      sources |= source << i;
      whole |= (decode & row) << i;
      heads |= (decode & (row ^ 1)) << i;
      shared[i] = static_cast<uint32_t>(need);
      need = wanted != 0 ? (source != 0 ? 0 : lcp[i]) : need;
      capacity +=
        (decode & row) * (lcp[i] + uint64_t{enc[i]} * fsst::kMaxExpansion);
    }
    auto* out = Reserve(buffer, capacity + kCopyChunk);
    uint64_t written = 0;
    const char* prev = nullptr;
    uint64_t prev_len = 0;
    bool chained = false;
    bool padded = false;
    const auto copy = [&](char* to, uint64_t bytes) IRS_FORCE_INLINE {
      if (padded) {
        CopyChunks(to, prev, bytes);
      } else {
        std::memcpy(to, prev, bytes);
      }
    };
    for (auto left = whole | heads | sources; left != 0; left &= left - 1) {
      const auto i = static_cast<uint32_t>(std::countr_zero(left));
      if ((sources >> i & 1) != 0) {
        const auto value = s.values[restart + i].AsView();
        prev = value.data();
        prev_len = value.size();
        chained = false;
        padded = false;
        continue;
      }
      if (lcp[i] > prev_len) [[unlikely]] {
        ThrowCorrupted("text", "front coding is inconsistent");
      }
      if ((heads >> i & 1) != 0) {
        auto* head = Reserve(chain, shared[i] + fsst::kPrefixSlack);
        if (!chained && lcp[i] != 0) {
          copy(head, lcp[i]);
        }
        prev_len = DecodeShared(decoder, s.Data() + off[i], enc[i], lcp[i],
                                shared[i], head);
        prev = head;
        chained = true;
        padded = true;
        continue;
      }
      chained = false;
      auto* at = out + written;
      if (lcp[i] != 0) {
        copy(at, lcp[i]);
      }
      const auto room = capacity - (written + lcp[i]);
      const auto dec =
        enc[i] == 0
          ? 0
          : decoder.DecodePrefix(s.Data() + off[i], enc[i], at + lcp[i], room);
      if (dec > room) [[unlikely]] {
        ThrowCorrupted("text", "entry is inconsistent");
      }
      prev = at;
      prev_len = lcp[i] + dec;
      padded = true;
      written += prev_len;
      visit(i, std::string_view{at, prev_len});
    }
    Release(buffer, capacity + kCopyChunk - written);
  }

  template<typename Frames>
  void DecodeGroup(Frames& s, uint32_t f, uint32_t g) {
    const auto first = s.frames[f].first_entry + g * kChainRestart;
    const auto end = std::min<uint32_t>(first + kChainRestart, s.FrameEnd(f));
    DecodeGroups(s, f, g, end, s.header.data_size,
                 ChainCapacity(s.length_reader, s.prefix_reader, first, end));
  }

  template<typename Frames>
  std::string_view DecodeHead(Frames& s, uint32_t f, uint32_t g) {
    const auto e = s.frames[f].first_entry + g * kChainRestart;
    if (s.decoded[f] || group_decoded[groups.Base(f) + g]) {
      return s.values[e].AsView();
    }
    std::string_view head;
    WalkInPlace(decoder, s.Data(), s.length_reader, s.prefix_reader, e, e + 1,
                groups.Offset(s.length_reader, s.frames[f], f, g),
                s.header.data_size, probe, [&](uint32_t, std::string_view v) {
                  head = v;
                  return true;
                });
    return head;
  }

  template<typename Frames, typename Before>
  uint32_t Bound(Frames& s, Before before) {
    SDB_ASSERT(!s.frames.empty());
    const auto lo = PartitionIndex(0, s.frames.size(), [&](size_t f) {
      return before(DecodeHead(s, static_cast<uint32_t>(f), 0));
    });
    if (lo == 0) {
      return s.frames[0].first_entry;
    }
    const auto f = static_cast<uint32_t>(lo - 1);
    const auto glo = PartitionIndex(1, groups.Groups(f), [&](size_t i) {
      return before(DecodeHead(s, f, static_cast<uint32_t>(i)));
    });
    const auto g = static_cast<uint32_t>(glo - 1);
    const auto first = s.frames[f].first_entry + g * kChainRestart;
    const auto end = std::min<uint32_t>(first + kChainRestart, s.FrameEnd(f));
    if (s.decoded[f] || group_decoded[groups.Base(f) + g]) {
      for (auto e = first; e < end; ++e) {
        if (!before(s.values[e].AsView())) {
          return e;
        }
      }
      return end;
    }
    return WalkInPlace(
      decoder, s.Data(), s.length_reader, s.prefix_reader, first, end,
      groups.Offset(s.length_reader, s.frames[f], f, g), s.header.data_size,
      probe, [&](uint32_t, std::string_view v) { return before(v); });
  }

  template<ColumnOutput O, typename Frames, typename Visit>
  void FrameLengths(Frames& s, uint32_t f, const FrameMeta& m, uint32_t from,
                    uint32_t to, Visit&& visit) {
    if constexpr (O == ColumnOutput::OctetLength) {
      runs.End(
        f, to,
        ChainSizes(
          decoder, s.Data(), s.length_reader, s.prefix_reader, from, to,
          runs.Start(s.length_reader, groups, m, f, from), CompEnd(m),
          from == m.first_entry ? 0 : std::numeric_limits<uint64_t>::max(),
          visit));
    } else {
      const auto g = (from - m.first_entry) / kChainRestart;
      const auto restart = m.first_entry + g * kChainRestart;
      const auto enc_off = groups.Offset(s.length_reader, m, f, g);
      if constexpr (Frames::kDedup) {
        ChainChars(decoder, decoder.LeadMasks(), s.Data(), s.length_reader,
                   s.prefix_reader, restart, from, to, enc_off, CompEnd(m),
                   bits, visit);
      } else {
        WalkInPlace(decoder, s.Data(), s.length_reader, s.prefix_reader,
                    restart, to, enc_off, CompEnd(m), chain,
                    [&](uint32_t e, std::string_view v) IRS_FORCE_INLINE {
                      if (e >= from) {
                        visit(e,
                              duckdb::Utf8CharacterCount(v.data(), v.size()));
                      }
                      return true;
                    });
      }
    }
  }

  template<typename Frames, typename Visit>
  void FramePrefixes(Frames& s, uint32_t f, const FrameMeta& m, uint32_t first,
                     uint32_t to, Visit& visit) {
    const auto g = (first - m.first_entry) / kChainRestart;
    ChainPrefixes(decoder, s.Data(), s.length_reader, s.prefix_reader,
                  m.first_entry + g * kChainRestart, first, to,
                  groups.Offset(s.length_reader, m, f, g), CompEnd(m),
                  m.raw_len,
                  Reserve(chain, std::min<uint64_t>(visit.Bound(), m.raw_len) +
                                   fsst::kPrefixSlack),
                  visit);
  }

  uint64_t HeapBytes() const noexcept { return group_heap_bytes; }

  fsst::Decoder<Impl> decoder;
  LeadBits bits;
  ChainGroups groups;
  RunCursor runs;
  std::vector<uint8_t> group_decoded;
  std::vector<uint16_t> group_rows;
  std::vector<ChainEnd> prefixes;
  static_assert(kChainRestart <= 8 * sizeof(uint16_t));
  uint64_t group_heap_bytes = 0;
  uint32_t group_frame = kNoFrame;
  std::string probe;
  std::string chain;
  std::string counted;
};

template<typename Impl>
struct Fetch {
  void Reset(const Header& h, duckdb::data_ptr_t base) {
    decoder.reset();
    groups.Clear();
    lcps = PackedReader{base + h.off_lcps, h.lcp_width};
    offsets = PackedReader{base + h.off_lengths, h.length_width};
    walked = 0;
  }

  uint64_t Walked() const noexcept { return walked; }

  uint64_t DecodedBytes() const noexcept { return 0; }

  ChainTail Tail(const ColumnSegment& segment, const Header& h,
                 duckdb::data_ptr_t base, PackedReader& lengths, uint32_t lo,
                 const FrameMeta& f, uint32_t entry) {
    if (groups.Empty()) {
      Open(segment, h, base);
    }
    const uint32_t group = (entry - f.first_entry) / kChainRestart;
    return DecodeChainHeads(
      *decoder, reinterpret_cast<const char*>(base + h.off_data), lengths, lcps,
      f.first_entry + group * kChainRestart, entry,
      groups.Offset(offsets, f, lo, group), h.data_size, chain, walked);
  }

  void Emit(const ColumnSegment& segment, const Header& h,
            duckdb::data_ptr_t base, PackedReader& lengths, uint32_t lo,
            const FrameMeta& f, uint32_t entry, duckdb::Vector& result,
            duckdb::idx_t result_idx, bool) {
    const auto tail = Tail(segment, h, base, lengths, lo, f, entry);
    auto* out = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result);
    if (tail.lcp + tail.enc == 0) {
      out[result_idx] = duckdb::string_t{};
      return;
    }
    auto& heap = duckdb::StringVector::GetStringAllocator(result);
    const auto decoded = DecodeAfter<fsst::kMaxExpansion>(
      *decoder, {chain.data(), tail.lcp}, tail.in, tail.enc, heap);
    const duckdb::string_t value{decoded};
    if (value.IsInlined()) {
      heap.ShrinkHead(decoded.size());
    }
    out[result_idx] = value;
  }

  uint64_t ByteLength(const ColumnSegment& segment, const Header& h,
                      duckdb::data_ptr_t base, PackedReader& lengths,
                      uint32_t lo, const FrameMeta& f, uint32_t entry) {
    if (groups.Empty()) {
      Open(segment, h, base);
    }
    uint64_t size = 0;
    ChainSizes(*decoder, reinterpret_cast<const char*>(base + h.off_data),
               lengths, lcps, entry, entry + 1,
               groups.EntryOffset(offsets, f, lo, entry), CompEnd(f),
               std::numeric_limits<uint64_t>::max(),
               [&](uint32_t, uint64_t n) IRS_FORCE_INLINE { size = n; });
    return size;
  }

  uint64_t CharLength(const ColumnSegment& segment, const Header& h,
                      duckdb::data_ptr_t base, PackedReader& lengths,
                      uint32_t lo, const FrameMeta& f, uint32_t entry, bool) {
    const auto tail = Tail(segment, h, base, lengths, lo, f, entry);
    return decoder->Chars(tail.in, tail.enc, decoder->LeadMasks()) +
           duckdb::Utf8CharacterCount(chain.data(), tail.lcp);
  }

  void Open(const ColumnSegment& segment, const Header& h,
            duckdb::const_data_ptr_t base) {
    decoder.emplace();
    ImportSymbols(*decoder, segment, h, base, chain);
    groups.Reset(h, base);
  }

  std::optional<fsst::Decoder<Impl>> decoder;
  PackedReader lcps{nullptr, 0};
  PackedReader offsets{nullptr, 0};
  ChainGroups groups;
  std::string chain;
  uint64_t walked = 0;
};

template<typename Impl, typename Rows>
class CompressionState final : public SortedCompressionState<Rows> {
  using Base = SortedCompressionState<Rows>;

 public:
  static constexpr ByteCodec kCodec = Impl::kCodec;

  CompressionState(ColumnDataCheckpointData& data, DedupScratch& dedup)
    : Base{kCodec, data.type, dedup, data.tuning.strings,
           data.params.segment_target},
      _codec{data.Get<fsst::SharedEncoder<Impl>>().encoder} {}

  void FinalizeCompress();

 private:
  using Base::_frames;
  using Base::_out;
  using Base::_rows;
  using Base::_target;

  fsst::Encoder<Impl>& _codec;
  std::vector<uint32_t> _lcp_stream;
};

template<typename Impl, typename Rows>
void CompressionState<Impl, Rows>::FinalizeCompress() {
  this->Sort();
  const auto lengths = _rows.Lengths();
  const auto rows = _rows.View();
  const auto entries = rows.entries;
  const auto first_entry = rows.first_entry;
  auto& data = _out->bytes;
  _lcp_stream.assign(first_entry, 0);
  _frames.clear();
  uint32_t max_lcp = 0;
  uint64_t frame_raw = 0;
  uint64_t frame_first = 0;
  uint64_t suffixes = 0;
  for (size_t i = 0; i < entries.size(); ++i) {
    const auto& entry = entries[i];
    const auto size = entry.GetSize();
    if (frame_raw != 0 && frame_raw + size > kFsstFrameRawBytes) {
      _frames.emplace_back(static_cast<uint32_t>(frame_first),
                           static_cast<uint32_t>(frame_raw), 0, 0);
      frame_raw = 0;
      frame_first = i;
    }
    const uint32_t lcp = (i - frame_first) % kChainRestart == 0
                           ? 0
                           : CommonPrefix(entries[i - 1], entry);
    _lcp_stream.emplace_back(lcp);
    max_lcp = std::max(max_lcp, lcp);
    frame_raw += size;
    suffixes += size - lcp;
  }
  if (!entries.empty()) {
    _frames.emplace_back(static_cast<uint32_t>(frame_first),
                         static_cast<uint32_t>(frame_raw), 0, 0);
  }
  const auto skip = std::span{_lcp_stream}.subspan(first_entry);
  size_t done = 0;
  const auto encode = [&](uint64_t capacity) {
    auto* out = data.Extend(capacity);
    const auto encoded =
      _codec.Encode(entries.subspan(done), skip.subspan(done), out, capacity,
                    lengths.subspan(done));
    data.Shrink(capacity - encoded.bytes);
    for (auto i = done; i < done + encoded.strings; ++i) {
      suffixes -= entries[i].GetSize() - skip[i];
    }
    done += encoded.strings;
  };
  encode(suffixes + fsst::kEncodeSlack);
  if (done != entries.size()) {
    encode(fsst::kEncodeExpansion * suffixes + fsst::kEncodeSlack);
    SDB_ENSURE(done == entries.size(), "fsst: compression ran out of space");
  }
  size_t off = 0;
  uint32_t max_enc = 0;
  for (size_t f = 0; f < _frames.size(); ++f) {
    auto& frame = _frames[f];
    const size_t end =
      f + 1 < _frames.size() ? _frames[f + 1].first_entry : entries.size();
    frame.comp_off = static_cast<uint32_t>(off);
    for (size_t e = frame.first_entry; e < end; ++e) {
      off += lengths[e];
      max_enc = std::max(max_enc, lengths[e]);
    }
    frame.comp_len = static_cast<uint32_t>(off - frame.comp_off);
    frame.first_entry += first_entry;
  }
  _lcp_stream.resize(
    duckdb::BitpackingPrimitives::RoundUpToAlgorithmGroupSize(EntryCount(rows)),
    0);
  const auto table = _codec.SymbolTable();
  const auto symtab = Impl::kSharedTable ? std::string_view{} : table;
  RecordRatio(this->History(), rows.raw, data.Size() + symtab.size(), _target);
  _rows.Write(
    {
      .codec = kCodec,
      .frames = _frames,
      .max_length = max_enc,
      .lcps = _lcp_stream,
      .max_lcp = max_lcp,
      .symtab = symtab,
      .shared = Impl::kSharedTable ? table : std::string_view{},
    },
    *_out);
}

}  // namespace
}  // namespace irs::codecs::text::fsst_front
namespace irs::codecs {

/*
Data layout per PlainScan segment, one block of one column; a text column's
row group is cut into segments of about kDefaultColSegmentTarget encoded bytes:
+------------------------------------------------------+
|                        Header                        |
|   +----------------------------------------------+   |
|   |   Header (string_layout.hpp), 72 bytes       |   |
|   +----------------------------------------------+   |
|   codec of the row codes, level, bit widths,         |
|   counts, section offsets, flags, decoded size       |
+------------------------------------------------------+
|                     Frame table                      |
|   +----------------------------------------------+   |
|   |   FrameMeta frames[frame_count]              |   |
|   +----------------------------------------------+   |
|   first entry, decoded size and stored range         |
|   of each frame in Data                              |
+------------------------------------------------------+
|                    Entry lengths                     |
|   +----------------------------------------------+   |
|   |   bitpacked encoded length[entry_count]      |   |
|   +----------------------------------------------+   |
|   length of each row's FSST-encoded suffix,          |
|   0 for a NULL row                                   |
+------------------------------------------------------+
|                   Shared prefixes                    |
|   +----------------------------------------------+   |
|   |   bitpacked lcp[entry_count]                 |   |
|   +----------------------------------------------+   |
|   bytes shared with the previous entry; 0 on a       |
|   frame's first entry and every 16th after it        |
+------------------------------------------------------+
|                     Symbol table                     |
|   +----------------------------------------------+   |
|   |   FSST symbol table with 8-bit codes, about  |   |
|   |   2 KiB at most                              |   |
|   +----------------------------------------------+   |
|   trained once per row group; each segment stores    |
|   a copy; a table with 12-bit codes, up to 36 KiB,   |
|   is stored once for the row group, outside its      |
|   segments: the block's metadata says where, and     |
|   this section is empty                              |
+------------------------------------------------------+
|                         Data                         |
|   +----------------------------------------------+   |
|   |   FSST-encoded suffixes                      |   |
|   +----------------------------------------------+   |
|   frames of up to 16 KiB of decoded entries; a       |
|   longer entry is a frame of its own                 |
+------------------------------------------------------+
Sections start at 8-byte boundaries.
*/

namespace {

template<typename Impl>
using PlainFsst = text::fsst_front::CompressionState<Impl, text::PlainRows>;

template<typename Impl>
using DictFsst = text::fsst_front::CompressionState<Impl, text::DictionaryRows>;

}  // namespace

constinit const Codec kFsstFrontCodec =
  text::StringCodec<text::PlainScan<text::fsst_front::Scan<text::fsst::Fsst8>>,
                    PlainFsst<text::fsst::Fsst8>>();

constinit const Codec kFsst12FrontCodec =
  text::StringCodec<text::PlainScan<text::fsst_front::Scan<text::fsst::Fsst12>>,
                    PlainFsst<text::fsst::Fsst12>>();

/*
Data layout per DictionaryScan segment, one block of one column; a text
column's row group is cut into segments of about kDefaultColSegmentTarget
encoded bytes:
+------------------------------------------------------+
|                        Header                        |
|   +----------------------------------------------+   |
|   |   Header (string_layout.hpp), 72 bytes       |   |
|   +----------------------------------------------+   |
|   codec of the row codes, level, bit widths,         |
|   counts, section offsets, flags, decoded size       |
+------------------------------------------------------+
|                     Frame table                      |
|   +----------------------------------------------+   |
|   |   FrameMeta frames[frame_count]              |   |
|   +----------------------------------------------+   |
|   first entry, decoded size and stored range         |
|   of each frame in Data                              |
+------------------------------------------------------+
|                    Entry lengths                     |
|   +----------------------------------------------+   |
|   |   bitpacked encoded length[entry_count]      |   |
|   +----------------------------------------------+   |
|   length of each entry's FSST-encoded suffix;        |
|   entry 0 is NULL, then the distinct values in       |
|   sorted order                                       |
+------------------------------------------------------+
|                   Shared prefixes                    |
|   +----------------------------------------------+   |
|   |   bitpacked lcp[entry_count]                 |   |
|   +----------------------------------------------+   |
|   bytes shared with the previous entry; 0 on a       |
|   frame's first entry and every 16th after it        |
+------------------------------------------------------+
|                      Row codes                       |
|   +----------------------------------------------+   |
|   |   numeric codec segment of code[row_count]   |   |
|   +----------------------------------------------+   |
|   row -> entry, code 0 is NULL                       |
+------------------------------------------------------+
|                     Symbol table                     |
|   +----------------------------------------------+   |
|   |   FSST symbol table with 8-bit codes, about  |   |
|   |   2 KiB at most                              |   |
|   +----------------------------------------------+   |
|   trained once per row group; each segment stores    |
|   a copy; a table with 12-bit codes, up to 36 KiB,   |
|   is stored once for the row group, outside its      |
|   segments: the block's metadata says where, and     |
|   this section is empty                              |
+------------------------------------------------------+
|                         Data                         |
|   +----------------------------------------------+   |
|   |   FSST-encoded suffixes                      |   |
|   +----------------------------------------------+   |
|   frames of up to 16 KiB of decoded entries; a       |
|   longer entry is a frame of its own                 |
+------------------------------------------------------+
Sections start at 8-byte boundaries.
*/

constinit const Codec kDictFsstFrontCodec = text::StringCodec<
  text::DictionaryScan<text::fsst_front::Scan<text::fsst::Fsst8>>,
  DictFsst<text::fsst::Fsst8>>();

constinit const Codec kDictFsst12FrontCodec = text::StringCodec<
  text::DictionaryScan<text::fsst_front::Scan<text::fsst::Fsst12>>,
  DictFsst<text::fsst::Fsst12>>();

}  // namespace irs::codecs
