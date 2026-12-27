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
#include <memory>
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
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/simd.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

inline constexpr size_t kNormChunk = 16;

template<uint32_t Bytes>
inline constexpr doc_id_t kNormWindow = Bytes == sizeof(uint32_t) ? 32 : 64;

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
    const uint32_t offset = first;
    const auto* const at = base + size_t{offset} * Bytes;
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
  if (HasAvx512() && n >= kNormChunk) {
    const doc_id_t last = docs[n - 1];
    const uint32_t spread = last - docs[0];
    if (spread < n / kNormChunk * kNormWindow<Bytes> &&
        last + kNormWindow<Bytes> <= region.end_doc) {
      ReadNormWindows<Bytes>(base, docs, values, n);
      return;
    }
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
  if (region.bits == 0) {
    std::fill_n(values, n, region.value);
    return;
  }
  Resolve<NormBytesAxis>(region.bits, [&]<uint32_t Bytes>() IRS_FORCE_INLINE {
    ReadNormSlotsOf<Bytes>(region, docs, values, n);
  });
}

inline constexpr uint32_t kNormBitsWords = 16;

#ifdef __AVX2__
template<uint32_t Bytes>
IRS_TARGET_AVX512_VBMI2 void ReadNormBitsOf(
  const byte_type* IRS_RESTRICT base, PostingBits bits,
  uint32_t* IRS_RESTRICT values) noexcept {
  using Live = std::conditional_t<
    Bytes == sizeof(uint8_t), uint64_t,
    std::conditional_t<Bytes == sizeof(uint16_t), uint32_t, uint16_t>>;
  constexpr uint32_t kLane = sizeof(__m512i) / Bytes;
  static_assert(kLane <= kPostingNormSlack);
  auto* out = values;
  const uint32_t origin = bits.origin;
  const auto* at = base + size_t{origin} * Bytes;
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

IRS_FORCE_INLINE inline bool ReadNormBits(
  const NormRegion& region, PostingBits bits,
  uint32_t* IRS_RESTRICT values) noexcept {
#ifdef __AVX2__
  const doc_id_t end = bits.origin + bits.count * BitsRequired<uint64_t>();
  if (bits.count == 0 || bits.count > kNormBitsWords || region.bits == 0 ||
      bits.origin < region.first_doc || end > region.end_doc ||
      !HasAvx512Vbmi2()) {
    return false;
  }
  Resolve<NormBytesAxis>(region.bits, [&]<uint32_t Bytes>() IRS_FORCE_INLINE {
    ReadNormBitsOf<Bytes>(region.base, bits, values);
  });
  return true;
#else
  return false;
#endif
}

IRS_FORCE_INLINE inline void PatchNorms(const NormRegion& region,
                                        const doc_id_t* IRS_RESTRICT docs,
                                        uint32_t* IRS_RESTRICT values,
                                        size_t n) {
  if (region.exceptions) {
    PatchNormSlots(
      region,
      [docs, first = region.first_doc](size_t i)
        IRS_FORCE_INLINE { return static_cast<uint32_t>(docs[i] - first); },
      values, n);
  }
}

template<uint32_t Bytes, bool Skip>
IRS_NO_INLINE void ReadNormWindowOf(const NormWindow window, uint32_t value,
                                    const doc_id_t* IRS_RESTRICT docs,
                                    uint32_t* IRS_RESTRICT values,
                                    size_t n) noexcept {
  uint32_t from = 0;
  for (size_t i = 0; i != n; ++i) {
    const auto hit = FindNormSlot(window, docs[i], from);
    from = hit.slot;
    if constexpr (Bytes == 0) {
      values[i] = value & -hit.present;
    } else {
      values[i] = LoadNormSlot<Bytes>(window.slots, hit.slot) & -hit.present;
    }
    if constexpr (Skip) {
      const auto next =
        hit.slot < window.count
          ? window.first_doc + static_cast<doc_id_t>(window.RowAt(hit.slot))
          : window.end_doc;
      while (i + 1 != n && docs[i + 1] < next) {
        values[++i] = 0;
      }
    }
  }
}

#ifdef __AVX2__
inline constexpr size_t kNormGroupRows = 32;

template<uint32_t Bytes, size_t Group>
IRS_FORCE_INLINE IRS_TARGET_AVX512_VBMI2 size_t ReadNormGroups(
  const NormWindow& window, uint32_t value, const doc_id_t* IRS_RESTRICT docs,
  uint32_t* IRS_RESTRICT values, size_t n) noexcept {
  const auto base = _mm512_set1_epi16(static_cast<int16_t>(window.first_doc));
  size_t i = 0;
  for (; i + Group <= n; i += Group) {
    const auto first = NormBucketStart(window, docs[i] - window.first_doc);
    const auto held = static_cast<__mmask32>(
      LowBits(std::min<size_t>(window.count - first, kNormGroupRows)));
    const auto rows =
      _mm512_add_epi16(_mm512_maskz_loadu_epi16(
                         held, window.rows + size_t{first} * sizeof(uint16_t)),
                       base);
    __mmask32 found = 0;
    for (size_t k = 0; k != Group; ++k) {
      found |= _mm512_cmpeq_epi16_mask(
        rows, _mm512_set1_epi16(static_cast<int16_t>(docs[i + k])));
    }
    found &= held;
    if (std::popcount(found) != Group) [[unlikely]] {
      if (found == 0) {
        break;
      }
      ReadNormWindowOf<Bytes, false>(window, value, docs + i, values + i,
                                     Group);
      continue;
    }
    if constexpr (Bytes == 0) {
      std::fill_n(values + i, Group, value);
    } else if constexpr (Bytes == sizeof(uint32_t)) {
      for (size_t k = 0; k != Group; ++k) {
        values[i + k] =
          LoadNormSlot<Bytes>(window.slots, first + std::countr_zero(found));
        found &= found - 1;
      }
    } else {
      const auto* const slots = window.slots + size_t{first} * Bytes;
      __m256i picked;
      if constexpr (Bytes == sizeof(uint8_t)) {
        picked = _mm256_cvtepu8_epi32(
          _mm256_castsi256_si128(_mm256_maskz_compress_epi8(
            found, _mm256_maskz_loadu_epi8(held, slots))));
      } else {
        picked = _mm256_cvtepu16_epi32(
          _mm512_castsi512_si128(_mm512_maskz_compress_epi16(
            found, _mm512_maskz_loadu_epi16(held, slots))));
      }
      std::memcpy(values + i, &picked, Group * sizeof(uint32_t));
    }
  }
  return i;
}

template<uint32_t Bytes>
IRS_TARGET_AVX512_VBMI2 void ReadNormWindowInGroups(
  const NormWindow window, uint32_t value, const doc_id_t* IRS_RESTRICT docs,
  uint32_t* IRS_RESTRICT values, size_t n, size_t rows) noexcept {
  if (rows > n * 5) {
    ReadNormWindowOf<Bytes, false>(window, value, docs, values, n);
    return;
  }
  size_t i = 0;
  if (rows * 2 <= n * 5) {
    i = ReadNormGroups<Bytes, 8>(window, value, docs, values, n);
  }
  i += ReadNormGroups<Bytes, 4>(window, value, docs + i, values + i, n - i);
  ReadNormWindowOf<Bytes, true>(window, value, docs + i, values + i, n - i);
}
#endif

IRS_FORCE_INLINE inline void ReadNormWindow(const NormRegion& region,
                                            const NormWindow& window,
                                            const doc_id_t* docs,
                                            uint32_t* values, size_t n) {
  SDB_ASSERT(docs[0] >= window.first_doc && docs[n - 1] < window.end_doc);
  const size_t rows = NormBucketStart(window, docs[n - 1] - window.first_doc) -
                      NormBucketStart(window, docs[0] - window.first_doc) + 1;
  Resolve<NormSlotBytesAxis>(
    region.bits, [&]<uint32_t Bytes>() IRS_FORCE_INLINE {
#ifdef __AVX2__
      if (HasAvx512Vbmi2()) {
        ReadNormWindowInGroups<Bytes>(window, region.value, docs, values, n,
                                      rows);
        return;
      }
#endif
      Resolve(rows * 2 < n, [&]<bool Skip>() IRS_FORCE_INLINE {
        ReadNormWindowOf<Bytes, Skip>(window, region.value, docs, values, n);
      });
    });
  PatchNorms(region, docs, values, n);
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
      duckdb::PageResidency::kPageSize +
    1;
  static constexpr uint64_t kMaxSpanPerPage = 2;
  static constexpr uint64_t kMaxGapPages = 2;
  static constexpr uint64_t kHintPages = 16;
  static constexpr uint64_t kDenseBytes =
    uint64_t{kPostingBlock} * ABSL_CACHELINE_SIZE;
  static constexpr size_t kBits = BitsRequired<uint64_t>();
  static constexpr uint32_t kPageShift =
    static_cast<uint32_t>(std::countr_zero(duckdb::PageResidency::kPageSize));

  IRS_FORCE_INLINE const byte_type* At(uint32_t doc) const noexcept {
    return _region->base + uint64_t{doc} * _bytes;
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
    if (PageAt(to - 1) - PageAt(from) < kHintPages) {
      HintBytes(from, to);
    }
  }

  IRS_NO_INLINE void HintWindows(const NormWindow& window) noexcept {
    if (_seen.empty()) {
      Init();
    }
    const auto first =
      _region->window + static_cast<size_t>(&window - _region->sparse.data());
    if (Test(first)) {
      return;
    }
    _probe = first == _probe_end ? std::min(_probe * 2, kMaxProbe) : 1;
    _probe_end = std::min(first + _probe, _region->window + _region->windows);
    const auto last = _column->Window(_probe_end - 1);
    HintBytes(_column->Window(first).data(), last.data() + last.size());
    for (auto at = first; at != _probe_end; ++at) {
      Set(at);
    }
  }

  void HintBytes(const byte_type* from, const byte_type* to) noexcept {
    const auto begin = PageAt(from);
    const auto end = PageAt(to - 1);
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
    const auto touched =
      CountBitRange(_seen.data(), static_cast<uint32_t>(_seen_at + lo),
                    static_cast<uint32_t>(_seen_at + hi + 1));
    if (touched * kMaxSpanPerPage < hi - lo + 1) {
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
    if (n > 1) {
      const uint32_t spread = docs[n - 1] - docs[0];
      if ((spread + uint64_t{1}) * _bytes <=
          uint64_t{n} * duckdb::PageResidency::kPageSize) {
        const uint32_t offset = docs[n - 1] - _region->first_doc;
        last = std::max<size_t>(last,
                                _region->window + (offset >> kNormWindowShift));
      }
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
    const uint32_t offset = doc - r.first_doc;
    const auto local = offset >> kNormWindowShift;
    _window = r.window + local;
    _window_first = r.first_doc + (local << kNormWindowShift);
    _window_end = std::min(_window_first + kNormWindowDocs, r.end_doc);
    _window_done = !_seen.empty() && Test(_window);
    if (_dense) {
      Ahead(_window);
    }
  }

  void Init() {
    duckdb::PageResidency::Poll(_column->PageCount() *
                                duckdb::PageResidency::kPageSize);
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

  IRS_FORCE_INLINE void Read(const doc_id_t* docs, uint32_t* values, size_t n,
                             PostingBits bits = {}) const {
    SDB_ASSERT(bits.count == 0 || n == kPostingBlock);
    SDB_ASSERT(bits.count == 0 || [&] {
      size_t i = 0;
      for (uint32_t w = 0; w != bits.count; ++w) {
        auto word =
          absl::little_endian::Load64(bits.words + w * sizeof(uint64_t));
        for (; word != 0; word &= word - 1, ++i) {
          const doc_id_t doc =
            bits.origin + w * BitsRequired<uint64_t>() + std::countr_zero(word);
          if (i == n || docs[i] != doc) {
            return false;
          }
        }
      }
      return i == n;
    }());
    if (!ReadNormBits(*_region, bits, values)) {
      ReadNormSlots(*_region, docs, values, n);
    }
    PatchNorms(*_region, docs, values, n);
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
             ? _region->Exception(
                 static_cast<uint32_t>(doc - _region->first_doc), value)
             : value;
  }

  void Position(const NormRegion& region) noexcept {
    _region = &region;
    _sparse = region.sparse.data();
    _bytes = _sparse ? 0 : region.bits / 8;
    _window_first = 0;
    _window_end = 0;
    _window_done = false;
  }

  const NormColumnReader* _column;
  const NormRegion* _region = nullptr;
  const NormWindow* _sparse = nullptr;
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

template<bool Multi, bool Paged, bool Sparse>
class PersistedNormReader : public NormReaderBase {
  static_assert(Multi || !Sparse);

 public:
  explicit PersistedNormReader(const NormColumnReader& column) noexcept
    : NormReaderBase{column} {
    SDB_ASSERT(Multi || column.RegionCount() == 1);
    SDB_ASSERT(Paged == column.Paged());
    SDB_ASSERT(Sparse == column.Sparse());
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
    if constexpr (Sparse) {
      if (_sparse) {
        uint32_t value = 0;
        FetchSparse(&doc, &value, 1);
        return value;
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
    FetchRegion(docs, values, n, bits);
  }

  IRS_FORCE_INLINE void FetchRegion(const doc_id_t* docs, uint32_t* values,
                                    size_t n, PostingBits bits = {}) {
    if constexpr (Sparse) {
      if (_sparse) {
        FetchSparse(docs, values, n);
        return;
      }
    }
    Track(docs, n);
    Read(docs, values, n, bits);
  }

  IRS_FORCE_INLINE void FetchSparse(const doc_id_t* docs, uint32_t* values,
                                    size_t n) {
    if (docs[0] >= _window_first && docs[n - 1] < _window_end) [[likely]] {
      ReadNormWindow(*_region, *_sparse, docs, values, n);
      return;
    }
    SplitSparse(docs, values, n);
  }

  IRS_NO_INLINE void SplitSparse(const doc_id_t* IRS_RESTRICT docs,
                                 uint32_t* IRS_RESTRICT values, size_t n) {
    const auto windows = _region->sparse;
    for (size_t i = 0; i != n;) {
      const auto window = FindNormWindow(windows, docs[i]);
      const auto first =
        window == windows.end() ? _region->end_doc : window->first_doc;
      auto j = i;
      while (j != n && docs[j] < first) {
        ++j;
      }
      std::memset(values + i, 0, (j - i) * sizeof(uint32_t));
      i = j;
      if (i == n) {
        return;
      }
      while (j != n && docs[j] < window->end_doc) {
        ++j;
      }
      if (i == j) {
        continue;
      }
      _sparse = &*window;
      _window_first = window->first_doc;
      _window_end = window->end_doc;
      if constexpr (Paged) {
        HintWindows(*window);
      }
      ReadNormWindow(*_region, *window, docs + i, values + i, j - i);
      i = j;
    }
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
      FetchRegion(docs + i, values + i, j - i);
      i = j;
    }
  }
};

inline std::unique_ptr<NormReader> MakePersistedNormReader(
  const NormColumnReader& column) {
  SDB_ASSERT(column.RegionCount() > 0);
  const auto make = [&]<bool Paged> -> std::unique_ptr<NormReader> {
    if (column.Sparse()) {
      return std::make_unique<PersistedNormReader<true, Paged, true>>(column);
    }
    if (column.RegionCount() == 1) {
      return std::make_unique<PersistedNormReader<false, Paged, false>>(column);
    }
    return std::make_unique<PersistedNormReader<true, Paged, false>>(column);
  };
  return column.Paged() ? make.template operator()<true>()
                        : make.template operator()<false>();
}

}  // namespace irs
