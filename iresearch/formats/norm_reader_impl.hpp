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

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <limits>
#include <type_traits>
#include <utility>
#include <vector>

#ifdef __AVX2__
#include <immintrin.h>
#endif

#include "iresearch/formats/column/norm_column_reader.hpp"
#include "iresearch/formats/column/norm_reader.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/cpu_features.hpp"
#include "iresearch/utils/memory.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/simd.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

inline constexpr size_t kNormChunk = 16;

template<uint32_t Bytes>
inline constexpr doc_id_t kNormWindow = Bytes == sizeof(uint32_t) ? 32 : 64;

template<uint32_t Bytes>
IRS_FORCE_INLINE inline uint32_t LoadNormSlot(const byte_type* base,
                                              doc_id_t doc) noexcept {
  const auto* const at = base + size_t{static_cast<uint32_t>(doc)} * Bytes;
  if constexpr (Bytes == sizeof(uint8_t)) {
    return *at;
  } else if constexpr (Bytes == sizeof(uint16_t)) {
    return absl::little_endian::Load16(at);
  } else {
    return absl::little_endian::Load32(at);
  }
}

#ifdef __AVX2__
template<uint32_t Bytes>
IRS_TARGET_AVX512 void ReadNormWindows(const byte_type* IRS_RESTRICT base,
                                       const doc_id_t* IRS_RESTRICT docs,
                                       uint32_t* IRS_RESTRICT values,
                                       size_t n) noexcept {
  size_t i = 0;
  for (; i + kNormChunk <= n; i += kNormChunk) {
    const auto first = docs[i];
    if (docs[i + kNormChunk - 1] - first >= kNormWindow<Bytes>) {
      for (auto j = i; j != i + kNormChunk; ++j) {
        values[j] = LoadNormSlot<Bytes>(base, docs[j]);
      }
      continue;
    }
    const auto* const at = base + size_t{static_cast<uint32_t>(first)} * Bytes;
    const auto rel =
      _mm512_sub_epi32(_mm512_loadu_si512(docs + i), _mm512_set1_epi32(first));
    __m512i picked;
    if constexpr (Bytes == sizeof(uint32_t)) {
      picked = _mm512_permutex2var_epi32(_mm512_loadu_si512(at), rel,
                                         _mm512_loadu_si512(at + 64));
    } else {
      __m512i lo;
      __m512i hi;
      if constexpr (Bytes == sizeof(uint16_t)) {
        lo = _mm512_loadu_si512(at);
        hi = _mm512_loadu_si512(at + 64);
      } else {
        lo = _mm512_cvtepu8_epi16(
          _mm256_loadu_si256(reinterpret_cast<const __m256i*>(at)));
        hi = _mm512_cvtepu8_epi16(
          _mm256_loadu_si256(reinterpret_cast<const __m256i*>(at + 32)));
      }
      const auto index = _mm512_castsi256_si512(_mm512_cvtepi32_epi16(rel));
      picked = _mm512_cvtepu16_epi32(
        _mm512_castsi512_si256(_mm512_permutex2var_epi16(lo, index, hi)));
    }
    _mm512_storeu_si512(values + i, picked);
  }
  for (; i != n; ++i) {
    values[i] = LoadNormSlot<Bytes>(base, docs[i]);
  }
}
#endif

template<uint32_t Bytes>
IRS_FORCE_INLINE inline void ReadNormSlotsOf(const NormRegion& region,
                                             const doc_id_t* IRS_RESTRICT docs,
                                             uint32_t* IRS_RESTRICT values,
                                             size_t n) noexcept {
  const auto* const base = region.base;
#ifdef __AVX2__
  if (HasAvx512() && n >= kNormChunk &&
      docs[n - 1] - docs[0] <
        static_cast<doc_id_t>(n / kNormChunk) * kNormWindow<Bytes> &&
      docs[n - 1] + kNormWindow<Bytes> <= region.end_doc) {
    ReadNormWindows<Bytes>(base, docs, values, n);
    return;
  }
#endif
  for (size_t i = 0; i != n; ++i) {
    values[i] = LoadNormSlot<Bytes>(base, docs[i]);
  }
}

IRS_FORCE_INLINE inline void ReadNormSlots(const NormRegion& region,
                                           const doc_id_t* IRS_RESTRICT docs,
                                           uint32_t* IRS_RESTRICT values,
                                           size_t n) noexcept {
  SDB_ASSERT(n != 0);
  switch (region.bits) {
    case 0:
      std::fill_n(values, n, region.value);
      return;
    case 8:
      ReadNormSlotsOf<sizeof(uint8_t)>(region, docs, values, n);
      return;
    case 16:
      ReadNormSlotsOf<sizeof(uint16_t)>(region, docs, values, n);
      return;
    default:
      SDB_ASSERT(region.bits == 32);
      ReadNormSlotsOf<sizeof(uint32_t)>(region, docs, values, n);
  }
}

inline constexpr uint32_t kNormBitsWords = 16;

#ifdef __AVX2__
template<uint32_t Bytes>
IRS_TARGET_AVX512_VBMI2 void ReadNormBitsOf(const byte_type* IRS_RESTRICT base,
                                            PostingBits bits,
                                            uint32_t* IRS_RESTRICT
                                              values) noexcept {
  using Live = std::conditional_t<
    Bytes == sizeof(uint8_t), uint64_t,
    std::conditional_t<Bytes == sizeof(uint16_t), uint32_t, uint16_t>>;
  constexpr uint32_t kLane = sizeof(__m512i) / Bytes;
  static_assert(kLane <= kPostingNormSlack);
  auto* out = values;
  const auto* at = base + size_t{static_cast<uint32_t>(bits.origin)} * Bytes;
  for (uint32_t w = 0; w != bits.count; ++w) {
    const auto word =
      absl::little_endian::Load64(bits.words + w * sizeof(uint64_t));
    for (uint32_t shift = 0; shift != BitsRequired<uint64_t>();
         shift += kLane, at += sizeof(__m512i)) {
      const auto live = static_cast<Live>(word >> shift);
      const auto slots = _mm512_loadu_si512(at);
      if constexpr (Bytes == sizeof(uint8_t)) {
        const auto kept = _mm512_maskz_compress_epi8(live, slots);
        _mm512_storeu_si512(
          out, _mm512_cvtepu8_epi32(_mm512_extracti32x4_epi32(kept, 0)));
        _mm512_storeu_si512(
          out + kNormChunk,
          _mm512_cvtepu8_epi32(_mm512_extracti32x4_epi32(kept, 1)));
        _mm512_storeu_si512(
          out + 2 * kNormChunk,
          _mm512_cvtepu8_epi32(_mm512_extracti32x4_epi32(kept, 2)));
        _mm512_storeu_si512(
          out + 3 * kNormChunk,
          _mm512_cvtepu8_epi32(_mm512_extracti32x4_epi32(kept, 3)));
      } else if constexpr (Bytes == sizeof(uint16_t)) {
        const auto kept = _mm512_maskz_compress_epi16(live, slots);
        _mm512_storeu_si512(
          out, _mm512_cvtepu16_epi32(_mm512_castsi512_si256(kept)));
        _mm512_storeu_si512(
          out + kNormChunk,
          _mm512_cvtepu16_epi32(_mm512_extracti64x4_epi64(kept, 1)));
      } else {
        _mm512_storeu_si512(out, _mm512_maskz_compress_epi32(live, slots));
      }
      out += std::popcount(live);
    }
  }
  SDB_ASSERT(out == values + kPostingBlock);
}
#endif

IRS_FORCE_INLINE inline bool ReadNormBits(const NormRegion& region,
                                          PostingBits bits,
                                          uint32_t* IRS_RESTRICT
                                            values) noexcept {
#ifdef __AVX2__
  if (bits.count == 0 || bits.count > kNormBitsWords || region.bits == 0 ||
      bits.origin < region.first_doc ||
      bits.origin + static_cast<doc_id_t>(bits.count *
                                          BitsRequired<uint64_t>()) >
        region.end_doc ||
      !HasAvx512Vbmi2()) {
    return false;
  }
  switch (region.bits) {
    case 8:
      ReadNormBitsOf<sizeof(uint8_t)>(region.base, bits, values);
      return true;
    case 16:
      ReadNormBitsOf<sizeof(uint16_t)>(region.base, bits, values);
      return true;
    default:
      SDB_ASSERT(region.bits == 32);
      ReadNormBitsOf<sizeof(uint32_t)>(region.base, bits, values);
      return true;
  }
#else
  return false;
#endif
}

IRS_NO_INLINE inline void PatchNormEscapes(const NormRegion& region,
                                           const doc_id_t* IRS_RESTRICT docs,
                                           uint32_t* IRS_RESTRICT values,
                                           size_t n) {
  size_t i = 0;
  const auto limit = static_cast<int32_t>(region.first_code - 1);
  for (; i + 8 <= n; i += 8) {
    ForEachSetBit(simd::MoveMask(simd::Load<simd::I32x8>(values + i) > limit),
                  [&](uint32_t bit) IRS_FORCE_INLINE {
                    values[i + bit] =
                      region.Exception(docs[i + bit], values[i + bit]);
                  });
  }
  for (; i != n; ++i) {
    if (values[i] >= region.first_code) {
      values[i] = region.Exception(docs[i], values[i]);
    }
  }
}

IRS_FORCE_INLINE inline void PatchNormSlots(const NormRegion& region,
                                            const doc_id_t* IRS_RESTRICT docs,
                                            uint32_t* IRS_RESTRICT values,
                                            size_t n) {
  bool escaped = false;
  for (size_t i = 0; i != n; ++i) {
    escaped |= values[i] >= region.first_code;
  }
  if (escaped) [[unlikely]] {
    PatchNormEscapes(region, docs, values, n);
  }
}

class NormReaderBase : public NormReader {
 public:
  score_t GetAvg() const noexcept final { return _avg; }

 protected:
  explicit NormReaderBase(const NormColumnReader& column) noexcept
    : _column{&column},
      _avg{
        column.NonZeroCount() == 0
          ? score_t{}
          : static_cast<score_t>(static_cast<double>(column.Sum()) /
                                 static_cast<double>(column.NonZeroCount()))} {}

  static constexpr size_t kCalls = 16;
  static constexpr size_t kMaxProbe = 64;
  static constexpr size_t kProbePages =
    ((kMaxProbe << kNormWindowShift) * sizeof(uint32_t)) /
      duckdb::PageResidency::PAGE_SIZE +
    1;
  static constexpr uint64_t kMaxSpanPerPage = 2;
  static constexpr uint64_t kMaxGapPages = 2;
  static constexpr uint64_t kHintPages = 16;
  static constexpr uint64_t kDenseBytes =
    uint64_t{kPostingBlock} * ABSL_CACHELINE_SIZE;
  static constexpr size_t kBits = BitsRequired<uint64_t>();
  static constexpr uint32_t kPageShift =
    static_cast<uint32_t>(std::countr_zero(duckdb::PageResidency::PAGE_SIZE));

  IRS_FORCE_INLINE const byte_type* At(doc_id_t doc) const noexcept {
    return _region->base + uint64_t{static_cast<uint32_t>(doc)} * _bytes;
  }

  IRS_FORCE_INLINE const byte_type* End(doc_id_t doc) const noexcept {
    return At(doc) + _bytes;
  }

  IRS_FORCE_INLINE uint64_t PageAt(const byte_type* at) const noexcept {
    return _region->page + ((reinterpret_cast<uintptr_t>(at) >> kPageShift) -
                            _region->first_page);
  }

  IRS_FORCE_INLINE uint64_t PageOf(doc_id_t doc) const noexcept {
    return PageAt(At(doc));
  }

  bool AllWarm(uint64_t first, uint64_t last) const noexcept {
    return _column->Residency().Test(first, last) > last - first;
  }

  IRS_NO_INLINE void HintPages(doc_id_t first, doc_id_t last) noexcept {
    const auto* const from = At(first);
    const auto* const to = End(last);
    const auto begin = PageAt(from);
    const auto end = PageAt(to - 1);
    if (end - begin >= kHintPages) {
      return;
    }
    const auto epoch = duckdb::PageResidency::Epoch();
    const bool valid = _column->Residency().Valid(epoch);
    if (valid && AllWarm(begin, end)) {
      return;
    }
    _column->Prefetch(from, static_cast<size_t>(to - from));
    if (valid || _column->Residency().Adopt(epoch)) {
      _column->Residency().Set(begin, end);
    }
  }

  IRS_FORCE_INLINE void Touched(const doc_id_t* docs, size_t n) noexcept {
    SDB_ASSERT(docs[0] >= _region->first_doc && docs[n - 1] < _region->end_doc);
    if (_bytes == 0) {
      return;
    }
    if (docs[0] < _window_first || docs[0] >= _window_end) [[unlikely]] {
      Enter(docs[0]);
    }
    if (_window_done && docs[n - 1] < _window_end) [[likely]] {
      return;
    }
    Cold(docs, n);
  }

  IRS_NO_INLINE void Cold(const doc_id_t* docs, size_t n) noexcept {
    if (_seen.empty()) {
      Init();
    }
    const auto epoch = duckdb::PageResidency::Epoch();
    const bool valid = _column->Residency().Valid(epoch);
    if (valid) {
      if (docs[n - 1] < _window_end) {
        const auto span = _column->Window(_window);
        if (AllWarm(PageAt(span.data()),
                    PageAt(span.data() + span.size() - 1))) {
          Set(_probed_at + _window);
          Done(_window);
          return;
        }
      } else if (AllWarm(PageOf(docs[0]), PageOf(docs[n - 1]))) {
        return;
      }
      if (Trusted(docs, n)) {
        return;
      }
    }
    if (Test(_probed_at + _window) || !Probe(docs, n, epoch, valid)) {
      Bring(docs, n, valid);
    }
    if (valid || _column->Residency().Adopt(epoch)) {
      for (size_t i = 0; i != n; ++i) {
        _column->Residency().Set(PageOf(docs[i]));
      }
    }
  }

  void Bring(const doc_id_t* docs, size_t n, bool valid) noexcept {
    const bool spread = PageOf(docs[0]) != PageOf(docs[n - 1]);
    auto first = std::numeric_limits<uint64_t>::max();
    uint64_t last = 0;
    for (size_t i = 0; i != n;) {
      auto end = PageOf(docs[i]);
      if (!Mark(end)) {
        ++i;
        continue;
      }
      const auto begin = end;
      first = std::min(first, end);
      size_t j = i + 1;
      for (; j != n; ++j) {
        const auto page = PageOf(docs[j]);
        if (page > end + kMaxGapPages + 1) {
          break;
        }
        Mark(page);
        end = page;
      }
      last = std::max(last, end);
      if (spread && !(valid && AllWarm(begin, end))) {
        const auto* from = At(docs[i]);
        _column->Prefetch(from, static_cast<size_t>(End(docs[j - 1]) - from));
      }
      i = j;
    }
    if (last < first) {
      return;
    }
    _recent[_fresh++ % kCalls] = {first, last};
    if (_fresh < kCalls) {
      return;
    }
    auto lo = first;
    auto hi = last;
    for (const auto& [a, b] : _recent) {
      lo = std::min(lo, a);
      hi = std::max(hi, b);
    }
    if (Count(lo, hi) * kMaxSpanPerPage < hi - lo + 1) {
      return;
    }
    _dense = true;
    const auto span = _column->Window(_window);
    const auto* at = At(docs[0]);
    _column->Prefetch(at, static_cast<size_t>(span.data() + span.size() - at));
    Done(_window);
    Ahead(_window + 1);
  }

  bool Trusted(const doc_id_t* docs, size_t n) const noexcept {
    for (size_t i = 0; i != n; ++i) {
      if (!_column->Residency().Test(PageOf(docs[i]))) {
        return false;
      }
    }
    return true;
  }

  bool Probe(const doc_id_t* docs, size_t n, uint32_t epoch,
             bool valid) noexcept {
    Set(_probed_at + _window);
    _probe = _window == _probe_end ? std::min(_probe * 2, kMaxProbe) : 1;
    auto last = _window + _probe - 1;
    if (n > 1 &&
        (uint64_t{static_cast<uint32_t>(docs[n - 1] - docs[0])} + 1) * _bytes <=
          uint64_t{n} * duckdb::PageResidency::PAGE_SIZE) {
      last = std::max<size_t>(
        last, _region->window +
                (static_cast<uint32_t>(docs[n - 1] - _region->first_doc) >>
                 kNormWindowShift));
    }
    last = std::min(
      {last, _window + kMaxProbe - 1, _region->window + _region->windows - 1});
    const auto* begin = _column->Window(_window).data();
    const auto tail = _column->Window(last);
    const auto* end = tail.data() + tail.size();
    std::array<unsigned char, kProbePages> pages;
    const auto page = duckdb::PageResidency::Query(
      begin, static_cast<size_t>(end - begin), pages);
    if (page == 0) {
      return false;
    }
    const auto base = reinterpret_cast<uintptr_t>(begin) / page;
    const auto resident = [&](const byte_type* from, const byte_type* to) {
      unsigned char all = 1;
      for (auto i = reinterpret_cast<uintptr_t>(from) / page - base,
                e = reinterpret_cast<uintptr_t>(to - 1) / page - base;
           i <= e; ++i) {
        all &= pages[i];
      }
      return (all & 1) != 0;
    };
    bool stale = false;
    const bool marks = valid || _column->Residency().Adopt(epoch);
    for (auto p = reinterpret_cast<uintptr_t>(begin) >> kPageShift,
              e = reinterpret_cast<uintptr_t>(end - 1) >> kPageShift;
         p <= e; ++p) {
      const auto column_page =
        PageAt(reinterpret_cast<const byte_type*>(p << kPageShift));
      if ((pages[(p << kPageShift) / page - base] & 1) == 0) {
        stale |= valid && _column->Residency().Test(column_page);
      } else if (marks) {
        _column->Residency().Set(column_page);
      }
    }
    if (stale) {
      duckdb::PageResidency::Invalidate();
    }
    const auto* at = At(docs[0]);
    if (resident(at, end)) {
      for (auto window = _window; window <= last; ++window) {
        Set(_probed_at + window);
        Done(window);
      }
      _probe_end = last + 1;
      return true;
    }
    _probe = 1;
    const auto head = _column->Window(_window);
    if (last != _window && resident(at, head.data() + head.size())) {
      Done(_window);
      _probe_end = _window + 1;
      return true;
    }
    return false;
  }

  void Ahead(size_t window) noexcept {
    SDB_ASSERT(_dense);
    uint64_t budget = duckdb::InputFile::MAX_HINT;
    for (const auto count = _column->WindowCount();
         window < count && budget != 0; ++window) {
      const auto span = _column->Window(window);
      budget -= std::min<uint64_t>(budget, span.size());
      if (Test(window)) {
        continue;
      }
      if (!duckdb::PageResidency::IsResident(span.data(), span.size())) {
        _column->Prefetch(span.data(), span.size());
      }
      Done(window);
    }
  }

  void Enter(doc_id_t doc) noexcept {
    const auto& r = *_region;
    const auto local =
      static_cast<uint32_t>(doc - r.first_doc) >> kNormWindowShift;
    _window = r.window + local;
    _window_first =
      r.first_doc + static_cast<doc_id_t>(local << kNormWindowShift);
    _window_end = std::min(_window_first + kNormWindowDocs, r.end_doc);
    _window_done = !_seen.empty() && Test(_window);
    if (_dense) {
      Ahead(_window);
    }
  }

  void Init() {
    duckdb::PageResidency::Poll(_column->PageCount() *
                                duckdb::PageResidency::PAGE_SIZE);
    const auto windows = _column->WindowCount();
    _probed_at = (windows + kBits - 1) / kBits * kBits;
    _seen_at = 2 * _probed_at;
    _seen.assign((_seen_at + _column->PageCount() + kBits - 1) / kBits, 0);
  }

  IRS_FORCE_INLINE bool Test(size_t bit) const noexcept {
    return (_seen[bit / kBits] >> (bit % kBits)) & 1;
  }

  IRS_FORCE_INLINE void Set(size_t bit) noexcept {
    _seen[bit / kBits] |= uint64_t{1} << (bit % kBits);
  }

  IRS_FORCE_INLINE bool Mark(uint64_t page) noexcept {
    const auto bit = _seen_at + page;
    if (Test(bit)) {
      return false;
    }
    Set(bit);
    return true;
  }

  void Done(size_t window) noexcept {
    Set(window);
    _window_done |= window == _window;
  }

  uint64_t Count(uint64_t lo, uint64_t hi) const noexcept {
    uint64_t count = 0;
    for (auto bit = _seen_at + lo, end = _seen_at + hi + 1; bit < end;) {
      const auto offset = bit % kBits;
      const auto take = std::min<uint64_t>(kBits - offset, end - bit);
      const auto mask =
        take == kBits ? ~uint64_t{0} : ((uint64_t{1} << take) - 1) << offset;
      count += std::popcount(_seen[bit / kBits] & mask);
      bit += take;
    }
    return count;
  }

  IRS_FORCE_INLINE void Read(const doc_id_t* docs, uint32_t* values, size_t n,
                             PostingBits bits = {}) const {
    SDB_ASSERT(bits.count == 0 || n == kPostingBlock);
    SDB_ASSERT(bits.count == 0 || [&] {
      size_t i = 0;
      for (uint32_t w = 0; w != bits.count; ++w) {
        auto word =
          absl::little_endian::Load64(bits.words + w * sizeof(uint64_t));
        for (; word != 0; word &= word - 1, ++i) {
          if (i == n || docs[i] != bits.origin + static_cast<doc_id_t>(
                                                   w * BitsRequired<uint64_t>() +
                                                   std::countr_zero(word))) {
            return false;
          }
        }
      }
      return i == n;
    }());
    if (!ReadNormBits(*_region, bits, values)) {
      ReadNormSlots(*_region, docs, values, n);
    }
    if (_region->exceptions) {
      PatchNormSlots(*_region, docs, values, n);
    }
  }

  IRS_FORCE_INLINE void Prefetch(doc_id_t doc, doc_id_t last) const noexcept {
    const auto* const at = At(doc);
    const auto span = static_cast<uint64_t>(At(last) - at);
    if (span > kDenseBytes) {
      return;
    }
    for (uint64_t offset = ABSL_CACHELINE_SIZE; offset <= span;
         offset += ABSL_CACHELINE_SIZE) {
      __builtin_prefetch(at + offset);
    }
  }

  IRS_FORCE_INLINE uint32_t ReadOne(doc_id_t doc) const {
    const auto value = _region->Slot(doc);
    return _region->exceptions && value >= _region->first_code
             ? _region->Exception(doc, value)
             : value;
  }

  void Position(const NormRegion& region) noexcept {
    _region = &region;
    _bytes = region.bits / 8;
    _window_first = 0;
    _window_end = 0;
    _window_done = false;
  }

  const NormColumnReader* _column;
  const NormRegion* _region = nullptr;
  uint32_t _bytes = 0;
  bool _window_done = false;
  bool _dense = false;
  doc_id_t _window_first = 0;
  doc_id_t _window_end = 0;
  size_t _window = 0;
  size_t _probe = 1;
  size_t _probe_end = std::numeric_limits<size_t>::max();
  size_t _probed_at = 0;
  size_t _seen_at = 0;
  uint64_t _fresh = 0;
  std::array<std::pair<uint64_t, uint64_t>, kCalls> _recent{};
  std::vector<uint64_t> _seen;
  score_t _avg;
};

template<bool Multi, bool Paged>
class PersistedNormReader : public NormReaderBase {
 public:
  explicit PersistedNormReader(const NormColumnReader& column) noexcept
    : NormReaderBase{column} {
    SDB_ASSERT(Multi || column.RegionCount() == 1);
    SDB_ASSERT(Paged == column.Paged());
    Position(column.Region(0));
  }

  void Get(std::span<const doc_id_t> docs, std::span<uint32_t> values) final {
    SDB_ASSERT(docs.size() <= values.size());
    if (docs.empty()) {
      return;
    }
    Fetch(docs.data(), values.data(), docs.size());
  }

  uint32_t Get(doc_id_t doc) final {
    SDB_ASSERT(doc_limits::valid(doc));
    if constexpr (Multi) {
      if (doc < _region->first_doc || doc >= _region->end_doc) [[unlikely]] {
        Position(_column->Locate(doc));
      }
    }
    Track(&doc, 1);
    return ReadOne(doc);
  }

  void GetScoreBlock(std::span<const doc_id_t, kScoreBlock> docs,
                     std::span<uint32_t, kScoreBlock> values) final {
    Fetch(docs.data(), values.data(), docs.size());
  }

  void GetPostingBlock(std::span<const doc_id_t, kPostingBlock> docs,
                       PostingNorms values, doc_id_t next_last,
                       PostingBits bits) final {
    Fetch(docs.data(), values.data(), docs.size(), bits);
    if (!doc_limits::valid(next_last)) {
      next_last = docs.back() + (docs.back() - docs.front());
    }
    if constexpr (Multi) {
      if (next_last >= _region->end_doc) {
        return;
      }
    }
    Prefetch(docs.back(), next_last);
  }

  void Hint(doc_id_t first, doc_id_t last) noexcept final {
    if constexpr (Paged) {
      if constexpr (Multi) {
        if (first < _region->first_doc || last >= _region->end_doc) {
          return;
        }
      }
      if (_bytes != 0) {
        HintPages(first, last);
      }
    }
  }

 private:
  IRS_FORCE_INLINE void Track(const doc_id_t* docs, size_t n) noexcept {
    if constexpr (Paged) {
      Touched(docs, n);
    }
  }

  IRS_FORCE_INLINE void Fetch(const doc_id_t* docs, uint32_t* values, size_t n,
                              PostingBits bits = {}) {
    SDB_ASSERT(std::is_sorted(docs, docs + n));
    if constexpr (Multi) {
      if (docs[0] < _region->first_doc || docs[n - 1] >= _region->end_doc)
        [[unlikely]] {
        Split(docs, values, n);
        return;
      }
    }
    Track(docs, n);
    Read(docs, values, n, bits);
  }

  void Split(const doc_id_t* IRS_RESTRICT docs, uint32_t* IRS_RESTRICT values,
             size_t n) {
    for (size_t i = 0; i != n;) {
      if (docs[i] < _region->first_doc || docs[i] >= _region->end_doc) {
        Position(_column->Locate(docs[i]));
      }
      size_t j = i + 1;
      while (j != n && docs[j] < _region->end_doc) {
        ++j;
      }
      Track(docs + i, j - i);
      Read(docs + i, values + i, j - i);
      i = j;
    }
  }
};

inline memory::managed_ptr<NormReader> MakePersistedNormReader(
  const NormColumnReader& column) {
  SDB_ASSERT(column.RegionCount() > 0);
  const auto make = [&]<bool Paged> -> memory::managed_ptr<NormReader> {
    if (column.RegionCount() == 1) {
      return memory::make_managed<PersistedNormReader<false, Paged>>(column);
    }
    return memory::make_managed<PersistedNormReader<true, Paged>>(column);
  };
  return column.Paged() ? make.template operator()<true>()
                        : make.template operator()<false>();
}

}  // namespace irs
