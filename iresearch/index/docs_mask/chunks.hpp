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
/// Copyright holder is SereneDB GmbH
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <roaring/bitset_util.h>
#include <roaring/containers/containers.h>

#include <algorithm>
#include <bit>
#include <cstdint>
#include <limits>
#include <type_traits>

#include "iresearch/index/docs_mask/base.hpp"
#include "iresearch/index/docs_mask/document_mask.hpp"
#include "iresearch/index/docs_mask/kernels.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs::docs_mask {

inline constexpr uint32_t kChunkShift = DocumentMask::kChunkShift;
inline constexpr uint32_t kChunkDocs = DocumentMask::kChunkDocs;
inline constexpr uint32_t kChunkLow = kChunkDocs - 1;
inline constexpr uint32_t kChunkWords =
  roaring::internal::BITSET_CONTAINER_SIZE_IN_WORDS;

struct Range {
  uint32_t first;
  uint32_t last;
};

class BitsetChunk {
 public:
  using Container = roaring::internal::bitset_container_t;
  static constexpr uint8_t kType = BITSET_CONTAINER_TYPE;

  BitsetChunk() = default;
  explicit BitsetChunk(const Container* bits) noexcept : _bits{bits} {}

  IRS_FORCE_INLINE const uint64_t* Words() const noexcept {
    return _bits->words;
  }

  IRS_FORCE_INLINE uint32_t NextUnset(uint32_t low) const noexcept {
    uint32_t w = low / 64;
    auto zeros = ~_bits->words[w] & HeadMask(low);
    while (zeros == 0) {
      if (++w == kChunkWords) {
        return kChunkDocs;
      }
      zeros = ~_bits->words[w];
    }
    return w * 64 + static_cast<uint32_t>(std::countr_zero(zeros));
  }

  IRS_FORCE_INLINE bool Next(uint32_t low, Range& out) const noexcept {
    const auto first = roaring::internal::bitset_container_index_equalorlarger(
      _bits, static_cast<uint16_t>(low));
    if (first < 0) {
      return false;
    }
    const auto start = static_cast<uint32_t>(first);
    out = {start, NextUnset(start)};
    return true;
  }

  template<bool kAndNot>
  IRS_FORCE_INLINE void Apply(uint32_t base, uint32_t lo, uint32_t hi,
                              uint32_t min, uint32_t max,
                              uint64_t* IRS_RESTRICT dst) const noexcept {
    ApplyWords<kAndNot>(_bits->words, kChunkWords, base, lo, hi, min, max, dst);
  }

  IRS_FORCE_INLINE uint32_t* FillLive(
    uint32_t base, uint32_t lo, uint32_t hi, uint32_t min,
    uint32_t* IRS_RESTRICT out) const noexcept {
    const auto* words = _bits->words;
    const auto first = lo - base;
    const auto last = hi - base;
    const auto shift = base - min;
    auto w = first / 64;
    auto head = HeadMask(first);
    for (const auto stop = last / 64; w < stop; ++w) {
      out = LiveWord(shift + w * 64, ~words[w] & head, out);
      head = ~uint64_t{0};
    }
    if (last % 64 != 0) {
      out = LiveWord(shift + w * 64, ~words[w] & head & TailMask(last), out);
    }
    return out;
  }

  IRS_FORCE_INLINE uint64_t Count(uint32_t first,
                                  uint32_t last) const noexcept {
    if (first >= last) {
      return 0;
    }
    return static_cast<uint64_t>(roaring::internal::bitset_lenrange_cardinality(
      _bits->words, first, last - first - 1));
  }

 private:
  const Container* _bits;
};

class ArrayChunk {
 public:
  using Container = roaring::internal::array_container_t;
  static constexpr uint8_t kType = ARRAY_CONTAINER_TYPE;

  ArrayChunk() = default;
  explicit ArrayChunk(const Container* array) noexcept
    : _values{array->array}, _size{array->cardinality}, _pos{0} {}

  IRS_FORCE_INLINE bool Next(uint32_t low, Range& out) noexcept {
    const auto* values = _values;
    const auto size = _size;
    auto pos = Seek(low);
    if (pos == size) {
      return false;
    }
    const uint32_t first = values[pos];
    uint32_t last = first + 1;
    while (++pos < size && values[pos] == last) {
      ++last;
    }
    out = {first, last};
    return true;
  }

  template<bool kAndNot>
  IRS_FORCE_INLINE void Apply(uint32_t base, uint32_t lo, uint32_t hi,
                              uint32_t min, uint32_t,
                              uint64_t* IRS_RESTRICT dst) noexcept {
    const auto* values = _values;
    const auto size = _size;
    auto i = Seek(lo - base);
    const auto stop = hi - base;
    const auto shift = base - min;
    while (i < size && values[i] < stop) {
      const auto offset = shift + values[i];
      const auto word = offset / 64;
      auto bits = uint64_t{1} << (offset % 64);
      for (++i; i < size && values[i] < stop; ++i) {
        const auto next = shift + values[i];
        if (next / 64 != word) {
          break;
        }
        bits |= uint64_t{1} << (next % 64);
      }
      docs_mask::Apply<kAndNot>(dst[word], bits);
    }
    _pos = i;
  }

  IRS_FORCE_INLINE uint32_t* FillLive(uint32_t base, uint32_t lo, uint32_t hi,
                                      uint32_t min,
                                      uint32_t* IRS_RESTRICT out) noexcept {
    const auto* values = _values;
    const auto size = _size;
    auto next = lo - base;
    auto i = Seek(next);
    const auto stop = hi - base;
    const auto shift = base - min;
    for (; i < size && values[i] < stop; ++i) {
      out = Sequence(shift + next, values[i] - next, out);
      next = values[i] + 1U;
    }
    _pos = i;
    return Sequence(shift + next, stop - next, out);
  }

  IRS_FORCE_INLINE uint64_t Count(uint32_t first,
                                  uint32_t last) const noexcept {
    const auto size = static_cast<uint32_t>(_size);
    return LowerBound(_values, size,
                      [last](uint16_t v) noexcept { return v < last; }) -
           LowerBound(_values, size,
                      [first](uint16_t v) noexcept { return v < first; });
  }

 private:
  static constexpr uint32_t kScanBlocks = 2;
  static constexpr int32_t kScanWidth = 16;
  static constexpr int32_t kRunSkip = 16;

  IRS_NO_INLINE static int32_t Forward(const uint16_t* values, int32_t pos,
                                       int32_t size, uint32_t low) noexcept;

  IRS_FORCE_INLINE int32_t Seek(uint32_t low) noexcept {
    const auto* values = _values;
    const auto size = _size;
    auto pos = _pos;
    if (pos > 0 && values[pos - 1] >= low) [[unlikely]] {
      pos = static_cast<int32_t>(
        LowerBound(values, static_cast<uint32_t>(size),
                   [low](uint16_t v) noexcept { return v < low; }));
    } else if (pos < size && values[pos] < low) {
      const auto skip = static_cast<int32_t>(low - values[pos]);
      if (skip <= kRunSkip && skip <= size - pos &&
          values[pos + skip - 1] == low - 1) {
        pos += skip;
      } else {
        ++pos;
        if (pos < size && values[pos] < low) {
          pos = Forward(values, pos + 1, size, low);
        }
      }
    }
    return _pos = pos;
  }

  const uint16_t* _values;
  int32_t _size;
  int32_t _pos;
};

class RunChunk {
 public:
  using Container = roaring::internal::run_container_t;
  static constexpr uint8_t kType = RUN_CONTAINER_TYPE;

  RunChunk() = default;
  explicit RunChunk(const Container* runs) noexcept
    : _runs{runs->runs}, _size{runs->n_runs}, _pos{0} {}

  IRS_FORCE_INLINE bool Next(uint32_t low, Range& out) noexcept {
    const auto pos = Seek(low);
    if (pos == _size) {
      return false;
    }
    const auto& run = _runs[pos];
    out = {std::max<uint32_t>(low, run.value), End(run)};
    return true;
  }

  template<bool kAndNot>
  IRS_FORCE_INLINE void Apply(uint32_t base, uint32_t lo, uint32_t hi,
                              uint32_t min, uint32_t,
                              uint64_t* IRS_RESTRICT dst) noexcept {
    const auto* runs = _runs;
    const auto size = _size;
    auto pos = Seek(lo - base);
    for (; pos < size && base + runs[pos].value < hi; ++pos) {
      const auto first = std::max(base + runs[pos].value, lo) - min;
      const auto last = std::min(base + End(runs[pos]), hi) - min;
      ApplyRange<kAndNot>(dst, first, last);
    }
    if (pos != 0 && base + End(runs[pos - 1]) > hi) {
      --pos;
    }
    _pos = pos;
  }

  IRS_FORCE_INLINE uint32_t* FillLive(uint32_t base, uint32_t lo, uint32_t hi,
                                      uint32_t min,
                                      uint32_t* IRS_RESTRICT out) noexcept {
    const auto* runs = _runs;
    const auto size = _size;
    auto next = lo - base;
    auto pos = Seek(next);
    const auto stop = hi - base;
    const auto shift = base - min;
    for (; pos < size && runs[pos].value < stop; ++pos) {
      if (runs[pos].value > next) {
        out = Sequence(shift + next, runs[pos].value - next, out);
      }
      next = std::max(next, End(runs[pos]));
    }
    if (pos != 0 && End(runs[pos - 1]) > stop) {
      --pos;
    }
    _pos = pos;
    if (next < stop) {
      out = Sequence(shift + next, stop - next, out);
    }
    return out;
  }

  IRS_FORCE_INLINE uint64_t Count(uint32_t first,
                                  uint32_t last) const noexcept {
    const auto* runs = _runs;
    const auto size = static_cast<uint32_t>(_size);
    uint64_t total = 0;
    for (auto pos = LowerBound(
           runs, size,
           [first](const Run& run) noexcept { return End(run) <= first; });
         pos < size && runs[pos].value < last; ++pos) {
      total += std::min(End(runs[pos]), last) -
               std::max<uint32_t>(runs[pos].value, first);
    }
    return total;
  }

 private:
  using Run = roaring::internal::rle16_t;

  IRS_FORCE_INLINE static uint32_t End(const Run& run) noexcept {
    return uint32_t{run.value} + run.length + 1;
  }

  IRS_FORCE_INLINE int32_t Seek(uint32_t low) noexcept {
    const auto* runs = _runs;
    const auto size = _size;
    auto pos = _pos;
    const auto before = [low](const Run& run) noexcept {
      return End(run) <= low;
    };
    if (pos > 0 && End(runs[pos - 1]) > low) [[unlikely]] {
      pos = static_cast<int32_t>(
        LowerBound(runs, static_cast<uint32_t>(size), before));
    } else if (pos < size && before(runs[pos])) {
      pos = static_cast<int32_t>(Gallop(runs, static_cast<uint32_t>(pos) + 1,
                                        static_cast<uint32_t>(size), before));
    }
    return _pos = pos;
  }

  const Run* _runs;
  int32_t _size;
  int32_t _pos;
};

class MixedChunk {
 public:
  MixedChunk() = default;
  IRS_FORCE_INLINE MixedChunk(const void* container, uint8_t type) noexcept
    : _type{type} {
    switch (type) {
      case BitsetChunk::kType:
        _bitset =
          BitsetChunk{static_cast<const BitsetChunk::Container*>(container)};
        break;
      case ArrayChunk::kType:
        _array =
          ArrayChunk{static_cast<const ArrayChunk::Container*>(container)};
        break;
      case RunChunk::kType:
        _run = RunChunk{static_cast<const RunChunk::Container*>(container)};
        break;
      default:
        SDB_UNREACHABLE();
    }
  }

  IRS_FORCE_INLINE bool Next(uint32_t low, Range& out) noexcept {
    switch (_type) {
      case BitsetChunk::kType:
        return _bitset.Next(low, out);
      case ArrayChunk::kType:
        return _array.Next(low, out);
      case RunChunk::kType:
        return _run.Next(low, out);
      default:
        SDB_UNREACHABLE();
    }
  }

  template<bool kAndNot>
  IRS_FORCE_INLINE void Apply(uint32_t base, uint32_t lo, uint32_t hi,
                              uint32_t min, uint32_t max,
                              uint64_t* IRS_RESTRICT dst) noexcept {
    switch (_type) {
      case BitsetChunk::kType:
        return _bitset.Apply<kAndNot>(base, lo, hi, min, max, dst);
      case ArrayChunk::kType:
        return _array.Apply<kAndNot>(base, lo, hi, min, max, dst);
      case RunChunk::kType:
        return _run.Apply<kAndNot>(base, lo, hi, min, max, dst);
      default:
        SDB_UNREACHABLE();
    }
  }

  IRS_FORCE_INLINE uint32_t* FillLive(uint32_t base, uint32_t lo, uint32_t hi,
                                      uint32_t min,
                                      uint32_t* IRS_RESTRICT out) noexcept {
    switch (_type) {
      case BitsetChunk::kType:
        return _bitset.FillLive(base, lo, hi, min, out);
      case ArrayChunk::kType:
        return _array.FillLive(base, lo, hi, min, out);
      case RunChunk::kType:
        return _run.FillLive(base, lo, hi, min, out);
      default:
        SDB_UNREACHABLE();
    }
  }

  IRS_FORCE_INLINE uint64_t Count(uint32_t first,
                                  uint32_t last) const noexcept {
    switch (_type) {
      case BitsetChunk::kType:
        return _bitset.Count(first, last);
      case ArrayChunk::kType:
        return _array.Count(first, last);
      case RunChunk::kType:
        return _run.Count(first, last);
      default:
        SDB_UNREACHABLE();
    }
  }

 private:
  union {
    BitsetChunk _bitset;
    ArrayChunk _array;
    RunChunk _run;
  };
  uint8_t _type;
};

template<MaskKind K>
using ChunkOf = std::conditional_t<
  Plural(K) == MaskKind::Bitsets, BitsetChunk,
  std::conditional_t<
    Plural(K) == MaskKind::Arrays, ArrayChunk,
    std::conditional_t<Plural(K) == MaskKind::Runs, RunChunk, MixedChunk>>>;

class DenseLayout {
 public:
  explicit DenseLayout(const DocumentMask* mask) noexcept;

  IRS_FORCE_INLINE uint32_t Count() const noexcept { return _count; }
  IRS_FORCE_INLINE uint32_t KeyAt(uint32_t i) const noexcept {
    return _first + i;
  }
  IRS_FORCE_INLINE doc_id_t Begin() const noexcept {
    return static_cast<doc_id_t>(_first << kChunkShift);
  }
  IRS_FORCE_INLINE BitsetChunk At(uint32_t i) const noexcept {
    return BitsetChunk{
      static_cast<const BitsetChunk::Container*>(_containers[i])};
  }
  IRS_FORCE_INLINE uint32_t Find(uint32_t key, uint32_t) const noexcept {
    return LowerBound(key);
  }
  IRS_FORCE_INLINE uint32_t LowerBound(uint32_t key) const noexcept {
    return key <= _first ? 0 : std::min(key - _first, _count);
  }

 private:
  const void* const* _containers;
  uint32_t _first;
  uint32_t _count;
};

template<typename Chunk>
class GappedLayout {
 public:
  explicit GappedLayout(const DocumentMask* mask) noexcept
    : _containers{mask != nullptr ? mask->Containers() : nullptr},
      _keys{mask != nullptr ? mask->Keys() : nullptr},
      _types{mask != nullptr ? mask->Types() : nullptr},
      _count{mask != nullptr ? mask->ContainerCount() : 0} {}

  IRS_FORCE_INLINE uint32_t Count() const noexcept { return _count; }
  IRS_FORCE_INLINE uint32_t KeyAt(uint32_t i) const noexcept {
    return _keys[i];
  }
  IRS_FORCE_INLINE Chunk At(uint32_t i) const noexcept {
    if constexpr (std::is_same_v<Chunk, MixedChunk>) {
      return MixedChunk{_containers[i], _types[i]};
    } else {
      return Chunk{
        static_cast<const typename Chunk::Container*>(_containers[i])};
    }
  }
  IRS_FORCE_INLINE uint32_t Find(uint32_t key, uint32_t from) const noexcept {
    for (uint32_t step = 0; step != 4; ++step, ++from) {
      if (from == _count || _keys[from] >= key) {
        return from;
      }
    }
    return from + docs_mask::LowerBound(
                    _keys + from, _count - from,
                    [key](uint16_t k) noexcept { return k < key; });
  }
  IRS_FORCE_INLINE uint32_t LowerBound(uint32_t key) const noexcept {
    return docs_mask::LowerBound(
      _keys, _count, [key](uint16_t k) noexcept { return k < key; });
  }

 private:
  const void* const* _containers;
  const uint16_t* _keys;
  const uint8_t* _types;
  uint32_t _count;
};

template<typename Chunk>
class SingleLayout {
 public:
  explicit SingleLayout(const DocumentMask* mask) noexcept
    : _container{mask->Containers()[0]}, _key{mask->Keys()[0]} {
    SDB_ASSERT(mask->ContainerCount() == 1);
  }

  static constexpr uint32_t Count() noexcept { return 1; }
  IRS_FORCE_INLINE uint32_t KeyAt(uint32_t) const noexcept { return _key; }
  IRS_FORCE_INLINE doc_id_t Begin() const noexcept {
    return static_cast<doc_id_t>(_key << kChunkShift);
  }
  IRS_FORCE_INLINE Chunk At(uint32_t) const noexcept {
    return Chunk{static_cast<const typename Chunk::Container*>(_container)};
  }
  IRS_FORCE_INLINE uint32_t LowerBound(uint32_t key) const noexcept {
    return static_cast<uint32_t>(key > _key);
  }

 private:
  const void* _container;
  uint32_t _key;
};

template<typename Derived, MaskKind K>
class Chunked : public DocsMaskBase<Derived> {
  friend class DocsMaskBase<Derived>;

  static constexpr bool kSingle = IsSingle(K);

  using Chunk = ChunkOf<K>;
  using Layout =
    std::conditional_t<kSingle, SingleLayout<Chunk>,
                       std::conditional_t<K == MaskKind::Bitsets, DenseLayout,
                                          GappedLayout<Chunk>>>;

 public:
  uint64_t CountIn(doc_id_t min, doc_id_t max) const noexcept;

  uint32_t FillLive(doc_id_t min, uint32_t count,
                    uint32_t* IRS_RESTRICT out) noexcept;

 protected:
  explicit Chunked(const DocumentMask* mask) noexcept : _layout{mask} {
    if constexpr (kSingle) {
      _cursor.index = 0;
      _cursor.chunk = _layout.At(0);
    }
  }

  MaskedSpan NextMasked(doc_id_t doc) noexcept;

  void SetMasked(doc_id_t min, doc_id_t max,
                 uint64_t* IRS_RESTRICT words) noexcept;

  void ClearMasked(doc_id_t min, doc_id_t max,
                   uint64_t* IRS_RESTRICT words) noexcept;

  Layout _layout;

 private:
  struct Cursor {
    uint32_t index = std::numeric_limits<uint32_t>::max();
    Chunk chunk{};
    doc_id_t from = 0;
  };

  template<bool kAndNot>
  IRS_FORCE_INLINE void Apply(doc_id_t min, doc_id_t max,
                              uint64_t* IRS_RESTRICT words) noexcept {
    if (min >= max) {
      return;
    }
    const auto count = _layout.Count();
    auto i = Locate(min);
    if constexpr (!kSingle) {
      _cursor.from = max;
    }
    const uint32_t from = min;
    const uint32_t end = max;
    for (; i < count; ++i) {
      Select(i);
      const auto base = _layout.KeyAt(i) << kChunkShift;
      if (base >= end) {
        break;
      }
      _cursor.chunk.template Apply<kAndNot>(base, std::max(from, base),
                                            std::min(end, base + kChunkDocs),
                                            from, end, words);
      if (base + kChunkDocs >= end) {
        break;
      }
    }
  }

  IRS_FORCE_INLINE uint32_t Locate(doc_id_t doc) const noexcept {
    const uint32_t at = doc;
    const auto key = at >> kChunkShift;
    if constexpr (kSingle) {
      return _layout.LowerBound(key);
    } else {
      const auto index = _cursor.index;
      if (doc < _cursor.from || index >= _layout.Count()) {
        return _layout.LowerBound(key);
      }
      return _layout.KeyAt(index) >= key ? index : _layout.Find(key, index + 1);
    }
  }

  IRS_FORCE_INLINE void Select(uint32_t i) noexcept {
    if constexpr (!kSingle) {
      if (i != _cursor.index) {
        _cursor.index = i;
        _cursor.chunk = _layout.At(i);
      }
    }
  }

  Cursor _cursor;
};

template<typename Derived, MaskKind K>
uint64_t Chunked<Derived, K>::CountIn(doc_id_t min,
                                      doc_id_t max) const noexcept {
  uint64_t total = 0;
  if (min >= max) {
    return total;
  }
  const auto count = _layout.Count();
  const uint32_t from = min;
  const uint32_t end = max;
  for (auto i = _layout.LowerBound(from >> kChunkShift); i < count; ++i) {
    const auto base = _layout.KeyAt(i) << kChunkShift;
    if (base >= end) {
      break;
    }
    const auto lo = std::max(from, base);
    const auto hi = std::min(end, base + kChunkDocs);
    total += _layout.At(i).Count(lo - base, hi - base);
  }
  return total;
}

template<typename Derived, MaskKind K>
uint32_t Chunked<Derived, K>::FillLive(doc_id_t min, uint32_t count,
                                       uint32_t* IRS_RESTRICT out) noexcept {
  SDB_ASSERT(count != 0);
  SDB_ASSERT(count <= detail::kWindowDocs);
  const uint32_t first = min;
  const auto max = first + count;
  auto* const begin = out;
  auto next = first;
  const auto chunks = _layout.Count();
  auto i = Locate(min);
  if constexpr (!kSingle) {
    _cursor.from = max;
  }
  for (; i < chunks; ++i) {
    Select(i);
    const auto base = _layout.KeyAt(i) << kChunkShift;
    if (base >= max) {
      break;
    }
    if (base > next) {
      out = Sequence(next - first, base - next, out);
      next = base;
    }
    const auto hi = std::min(max, base + kChunkDocs);
    out = _cursor.chunk.FillLive(base, next, hi, first, out);
    next = hi;
    if (hi == max) {
      break;
    }
  }
  if (next < max) {
    out = Sequence(next - first, max - next, out);
  }
  return out - begin;
}

template<typename Derived, MaskKind K>
MaskedSpan Chunked<Derived, K>::NextMasked(doc_id_t doc) noexcept {
  const auto count = _layout.Count();
  auto i = Locate(doc);
  if constexpr (!kSingle) {
    _cursor.from = doc;
  }
  const uint32_t at = doc;
  for (; i < count; ++i) {
    Select(i);
    const auto base = _layout.KeyAt(i) << kChunkShift;
    const uint32_t low = at > base ? at - base : 0;
    Range range;
    if (_cursor.chunk.Next(low, range)) {
      return {static_cast<doc_id_t>(base + range.first),
              static_cast<doc_id_t>(
                std::min<uint32_t>(base + range.last, doc_limits::kEOF))};
    }
  }
  return {doc_limits::kEOF, doc_limits::kEOF};
}

template<typename Derived, MaskKind K>
void Chunked<Derived, K>::SetMasked(doc_id_t min, doc_id_t max,
                                    uint64_t* IRS_RESTRICT words) noexcept {
  Apply<false>(min, max, words);
}

template<typename Derived, MaskKind K>
void Chunked<Derived, K>::ClearMasked(doc_id_t min, doc_id_t max,
                                      uint64_t* IRS_RESTRICT words) noexcept {
  Apply<true>(min, max, words);
}

}  // namespace irs::docs_mask
