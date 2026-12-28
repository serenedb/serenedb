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

#include <absl/base/optimization.h>

#include <algorithm>
#include <compare>
#include <cstdint>
#include <cstring>
#include <iresearch/common/bitpacking.hpp>
#include <iresearch/common/helper.hpp>
#include <iresearch/common/insertion_order_preserving_map.hpp>
#include <iresearch/common/types/string_type.hpp>
#include <iresearch/common/types/value.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/storage/arena_allocator.hpp>
#include <limits>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/formats/column/codecs/dictionary_cache.hpp"
#include "iresearch/formats/column/codecs/frame_meta.hpp"
#include "iresearch/formats/column/codecs/numeric/numeric_layout.hpp"
#include "iresearch/formats/column/codecs/text/string_layout.hpp"
#include "iresearch/formats/column/read_context.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/lower_bound.hpp"

namespace irs::codecs::text {

inline constexpr uint64_t kSingleRowCost = 100;
inline constexpr uint64_t kFrameRowCost = 25;
inline constexpr uint64_t kMeasuredRowCost = 16;
inline constexpr uint32_t kLazyFilterEntries = 4096;
inline constexpr duckdb::idx_t kFetchAhead = 16;

template<ColumnOutput O>
inline constexpr bool kReadsText =
  O == ColumnOutput::CharLength || O == ColumnOutput::Substring;

template<typename Leaf, ColumnOutput O>
inline constexpr bool kFromSizes =
  O == ColumnOutput::NonZeroLength ||
  (O == ColumnOutput::ByteLength && Leaf::kStoredSizes);

template<typename Leaf>
inline constexpr bool kMeasuresCodes = requires { &Leaf::Fetch::ByteLength; };

template<typename Leaf>
inline constexpr bool kReadsChains =
  Leaf::kCodec == ByteCodec::Fsst || Leaf::kCodec == ByteCodec::Fsst12;

struct EntryRun {
  uint32_t first;

  IRS_FORCE_INLINE duckdb::idx_t operator()(duckdb::idx_t i) const noexcept {
    return first + i;
  }

  IRS_FORCE_INLINE duckdb::idx_t Reached(duckdb::idx_t i) const noexcept {
    return first + i;
  }

  IRS_FORCE_INLINE duckdb::idx_t Until(uint64_t end, duckdb::idx_t,
                                       duckdb::idx_t count) const noexcept {
    return std::min<duckdb::idx_t>(count, end - first);
  }

  IRS_FORCE_INLINE uint32_t Bits(uint32_t base, duckdb::idx_t i,
                                 duckdb::idx_t end) const noexcept {
    return ((uint32_t{1} << (end - i)) - 1) << ((*this)(i)-base);
  }
};

struct SelectedEntries {
  uint32_t first;
  uint32_t end;
  const duckdb::sel_t* rows;

  IRS_FORCE_INLINE uint32_t operator()(duckdb::idx_t i) const noexcept {
    return first + rows[i];
  }

  IRS_FORCE_INLINE duckdb::idx_t Reached(duckdb::idx_t) const noexcept {
    return end;
  }

  IRS_FORCE_INLINE duckdb::idx_t Until(uint64_t end, duckdb::idx_t i,
                                       duckdb::idx_t count) const noexcept {
    return GallopIndex(
      i, count, [&](size_t k) IRS_FORCE_INLINE { return (*this)(k) < end; });
  }

  IRS_FORCE_INLINE uint32_t Bits(uint32_t base, duckdb::idx_t i,
                                 duckdb::idx_t end) const noexcept {
    uint32_t bits = 0;
    for (; i < end; ++i) {
      bits |= uint32_t{1} << ((*this)(i)-base);
    }
    return bits;
  }
};

struct PackedReader {
  PackedReader(duckdb::data_ptr_t src, uint8_t width)
    : src{src}, width{width} {}

  void Load(duckdb::idx_t group) {
    if (group != loaded) {
      duckdb::BitpackingPrimitives::UnPackBlock<uint32_t>(
        duckdb::data_ptr_cast(values), src + (group * kGroup * width) / 8,
        width);
      loaded = group;
    }
  }

  uint32_t At(duckdb::idx_t i) {
    Load(i / kGroup);
    return values[i % kGroup];
  }

  template<typename Visit, typename... Readers>
  IRS_FORCE_INLINE void ForEach(EntryRun entries, duckdb::idx_t i,
                                duckdb::idx_t end, Visit&& visit,
                                Readers&... readers) {
    while (i < end) {
      const duckdb::idx_t group = entries(i) / kGroup;
      Load(group);
      (readers.Load(group), ...);
      const auto stop = entries.Until((group + 1) * kGroup, i, end);
      const auto base = group * kGroup - entries.first;
      for (; i < stop; ++i) {
        visit(i, values[i - base], readers.values[i - base]...);
      }
    }
  }

  template<typename Visit, typename... Readers>
  IRS_FORCE_INLINE void ForEach(SelectedEntries entries, duckdb::idx_t i,
                                duckdb::idx_t end, Visit&& visit,
                                Readers&... readers) {
    for (; i < end; ++i) {
      const auto entry = entries(i);
      Load(entry / kGroup);
      (readers.Load(entry / kGroup), ...);
      visit(i, values[entry % kGroup], readers.values[entry % kGroup]...);
    }
  }

  uint64_t Sum(duckdb::idx_t first, duckdb::idx_t end) {
    uint64_t sum = 0;
    while (first < end) {
      const duckdb::idx_t group = first / kGroup;
      Load(group);
      const auto to = std::min<duckdb::idx_t>(end - group * kGroup, kGroup);
      for (auto i = first % kGroup; i < to; ++i) {
        sum += values[i];
      }
      first = (group + 1) * kGroup;
    }
    return sum;
  }

  void Read(duckdb::idx_t first, duckdb::idx_t count, uint32_t* out) {
    while (count != 0) {
      const duckdb::idx_t group = first / kGroup;
      Load(group);
      const auto at = first % kGroup;
      const auto take = std::min<duckdb::idx_t>(count, kGroup - at);
      std::memcpy(out, values + at, take * sizeof(uint32_t));
      out += take;
      first += take;
      count -= take;
    }
  }

  IRS_FORCE_INLINE std::array<uint32_t, 2 * kChainRestart> ReadChain(
    uint32_t restart, uint32_t count) {
    SDB_ASSERT(count <= kChainRestart);
    std::array<uint32_t, 2 * kChainRestart> chain;
    const auto group = restart / kGroup;
    const auto at = restart % kGroup;
    Load(group);
    std::memcpy(chain.data(), values + at, kChainRestart * sizeof(uint32_t));
    if (at + count > kGroup) {
      Load(group + 1);
      std::memcpy(chain.data() + kGroup - at, values,
                  kChainRestart * sizeof(uint32_t));
    }
    return chain;
  }

  duckdb::data_ptr_t src;
  uint8_t width;
  duckdb::idx_t loaded = std::numeric_limits<duckdb::idx_t>::max();
  alignas(ABSL_CACHELINE_SIZE) uint32_t values[kGroup + kChainRestart];
};

inline FrameMeta FrameAt(duckdb::const_data_ptr_t table, uint32_t f) noexcept {
  return duckdb::Load<FrameMeta>(table + f * kFrameMetaSize);
}

inline uint32_t FrameOfEntry(duckdb::const_data_ptr_t table, uint32_t hi,
                             uint32_t entry) noexcept {
  uint32_t lo = 0;
  while (hi - lo > 1) {
    const auto mid = lo + (hi - lo) / 2;
    if (FrameAt(table, mid).first_entry <= entry) {
      lo = mid;
    } else {
      hi = mid;
    }
  }
  return lo;
}

class ChainGroups {
 public:
  template<typename Entries>
  void Reset(uint32_t frame_count, Entries entries) {
    _base.resize(frame_count + 1);
    uint32_t groups = 0;
    for (uint32_t f = 0; f < frame_count; ++f) {
      const auto [first, end] = entries(f);
      if (end <= first) [[unlikely]] {
        ThrowCorrupted("text", "frame table is inconsistent");
      }
      _base[f] = groups;
      groups += (end - first + kChainRestart - 1) / kChainRestart;
    }
    _base[frame_count] = groups;
    _offsets.resize(groups);
    _known.assign(frame_count, 0);
    _last_entry = 0;
  }

  template<typename Frames>
  void Reset(const Frames& s) {
    Reset(static_cast<uint32_t>(s.frames.size()), [&](uint32_t f) {
      return std::pair{s.frames[f].first_entry, s.FrameEnd(f)};
    });
  }

  void Reset(const Header& h, duckdb::const_data_ptr_t base) {
    const auto* table = base + h.off_frames;
    Reset(h.frame_count, [&](uint32_t f) {
      return std::pair{FrameAt(table, f).first_entry,
                       f + 1 < h.frame_count ? FrameAt(table, f + 1).first_entry
                                             : h.entry_count};
    });
  }

  void Clear() noexcept { _base.clear(); }
  bool Empty() const noexcept { return _base.empty(); }
  uint32_t Count() const noexcept { return _base.back(); }
  uint32_t Base(uint32_t f) const noexcept { return _base[f]; }
  uint32_t Groups(uint32_t f) const noexcept { return _base[f + 1] - _base[f]; }

  uint64_t Offset(PackedReader& lengths, const FrameMeta& m, uint32_t f,
                  uint32_t g) {
    auto* offsets = _offsets.data() + _base[f];
    auto& known = _known[f];
    if (known == 0) {
      offsets[0] = m.comp_off;
      known = 1;
    }
    const uint64_t end = CompEnd(m);
    for (; known <= g; ++known) {
      const auto from = m.first_entry + (known - 1) * kChainRestart;
      const auto offset =
        offsets[known - 1] + lengths.Sum(from, from + kChainRestart);
      if (offset > end) [[unlikely]] {
        ThrowCorrupted("text", "front coding is inconsistent");
      }
      offsets[known] = offset;
    }
    return offsets[g];
  }

  void Learn(uint32_t f, uint32_t g, uint64_t offset) noexcept {
    if (g < Groups(f) && _known[f] == g) {
      _offsets[_base[f] + g] = offset;
      ++_known[f];
    }
  }

  uint64_t EntryOffset(PackedReader& lengths, const FrameMeta& m, uint32_t f,
                       uint32_t e) {
    const auto g = (e - m.first_entry) / kChainRestart;
    auto k = m.first_entry + g * kChainRestart;
    auto offset = Offset(lengths, m, f, g);
    if (k < _last_entry && _last_entry <= e) {
      k = _last_entry;
      offset = _last_offset;
    }
    for (; k < e; ++k) {
      offset += lengths.At(k);
    }
    _last_entry = e;
    _last_offset = offset;
    return offset;
  }

  template<typename Entry, typename Visit, typename... Readers>
  IRS_FORCE_INLINE void ForEach(PackedReader& lengths, const FrameMeta& m,
                                uint32_t f, duckdb::idx_t i, duckdb::idx_t end,
                                Entry entry_at, Visit&& visit,
                                Readers&... readers) {
    auto next = entry_at(i);
    auto offset = EntryOffset(lengths, m, f, next);
    const auto each = [&](duckdb::idx_t i, uint64_t size, auto... others)
                        IRS_FORCE_INLINE {
                          visit(i, offset, size, others...);
                          offset += size;
                        };
    if constexpr (std::is_same_v<Entry, EntryRun>) {
      lengths.ForEach(entry_at, i, end, each, readers...);
    } else {
      while (i < end) {
        const auto e = entry_at(i);
        offset = e - next < kChainRestart ? offset + lengths.Sum(next, e)
                                          : EntryOffset(lengths, m, f, e);
        const auto group = e / kGroup;
        lengths.Load(group);
        (readers.Load(group), ...);
        const auto base = group * kGroup;
        auto at = e - base;
        for (; i < end && entry_at(i) - base < kGroup; ++i) {
          for (; at != entry_at(i) - base; ++at) {
            offset += lengths.values[at];
          }
          each(i, lengths.values[at], readers.values[at]...);
          ++at;
        }
        next = base + at;
      }
    }
  }

 private:
  std::vector<uint32_t> _base;
  std::vector<uint32_t> _known;
  ScratchVector<uint64_t> _offsets;
  uint32_t _last_entry = 0;
  uint64_t _last_offset = 0;
};

struct EntryScan {
  template<typename Frames>
  explicit EntryScan(const Frames& s) : entry_decoded(s.header.entry_count, 0) {
    groups.Reset(s);
  }

  template<typename Self, typename Frames>
  void EnsureEntry(this Self& self, Frames& s, uint32_t e, uint32_t f) {
    if (self.entry_decoded[e]) {
      return;
    }
    const auto v = self.Decode(
      s, e, f, duckdb::StringVector::GetStringAllocator(s.dictionary->data));
    s.Keep(e, v);
    self.entry_heap_bytes += v.size();
    self.entry_decoded[e] = 1;
  }

  template<typename Frames>
  void DecodeInto(Frames& s, duckdb::Vector& result,
                  duckdb::idx_t result_offset, uint32_t first, uint32_t end) {
    s.WriteRange(result, result_offset, first, end);
  }

  template<typename Frames>
  void Select(Frames& s, duckdb::Vector& result, duckdb::idx_t result_offset,
              duckdb::idx_t count, SelectedEntries entry_at) {
    s.EnsureSparse(count, entry_at);
    s.WriteRefs(result, result_offset, count, entry_at);
  }

  template<typename Self, typename Frames, typename Before>
  uint32_t Bound(this Self& self, Frames& s, Before before) {
    SDB_ASSERT(!s.frames.empty());
    return static_cast<uint32_t>(PartitionIndex(
      s.frames[0].first_entry, s.header.entry_count, [&](size_t i) {
        const auto e = static_cast<uint32_t>(i);
        const auto f = s.FrameOf(e);
        if (s.decoded[f] || self.entry_decoded[e]) {
          return before(s.values[e].AsView());
        }
        return before(self.Decode(s, e, f, self.probe));
      }));
  }

  ChainGroups groups;
  std::vector<uint8_t> entry_decoded;
  uint64_t entry_heap_bytes = 0;
  std::string probe;
  ScratchVector<char> heads;
};

std::shared_ptr<DecodedDictionary> CachedDictionary(
  const ReadContext::CacheSlot& slot);

Header SegmentHeader(duckdb::const_data_ptr_t base,
                     const ColumnSegment& segment, Shape shape,
                     ByteCodec codec);

std::string_view SymbolTable(const ColumnSegment& segment, const Header& h,
                             duckdb::const_data_ptr_t base, std::string& copy);

struct EntryRange {
  uint32_t lo;
  uint32_t hi;

  auto operator<=>(const EntryRange&) const noexcept = default;
};

using EntryRanges = std::vector<EntryRange>;

EntryRanges Normalize(EntryRanges ranges);

EntryRanges Intersect(std::span<const EntryRange> a,
                      std::span<const EntryRange> b);

bool HoldsString(const duckdb::Value& value) noexcept;

const duckdb::Value* StringConstant(
  const duckdb::BoundConstantExpression& constant) noexcept;

inline uint64_t HeadBytes(const Header& h, const ScanColumn& column) noexcept {
  return std::min(h.raw_bytes / h.entry_count, column.TextBytes());
}

inline bool HeadsSave(const Header& h, const ScanColumn& column) noexcept {
  const auto head = HeadBytes(h, column);
  return (head + (head + 3) / 4) * h.entry_count <= h.raw_bytes;
}

template<typename Leaf>
bool LengthsPayWhole(const Header& h, uint64_t rows) noexcept {
  constexpr uint64_t kMeasuredAtOnce =
    Leaf::kCodec == ByteCodec::Fsst || Leaf::kCodec == ByteCodec::FsstPlus ? 12
                                                                           : 1;
  const auto bytes = h.data_size / h.entry_count / kMeasuredAtOnce;
  return rows * (bytes + kSingleRowCost) >=
         h.entry_count * (bytes + kMeasuredRowCost);
}

inline uint64_t DictionaryBytes(const Header& h) noexcept {
  return h.raw_bytes + uint64_t{h.entry_count} * (sizeof(duckdb::string_t) + 1);
}

template<typename Scratch>
char* Reserve(Scratch& scratch, uint64_t bytes) {
  if (scratch.size() < bytes) {
    scratch.resize(std::max<uint64_t>(bytes, scratch.size() * 2));
  }
  return scratch.data();
}

inline char* Reserve(duckdb::ArenaAllocator& arena, uint64_t bytes) {
  return duckdb::char_ptr_cast(arena.Allocate(bytes));
}

template<typename Scratch>
void Release(Scratch&, uint64_t) noexcept {}

inline void Release(duckdb::ArenaAllocator& arena, uint64_t bytes) {
  arena.ShrinkHead(bytes);
}

class SliceWriter {
 public:
  SliceWriter(OutputArgs args, uint64_t want, duckdb::Vector& result,
              duckdb::string_t* out)
    : _args{args},
      _least{uint64_t{args.skip} + args.take + (args.ascii ? 0 : 1)},
      _want{std::max(_least, want)},
      _strings{duckdb::StringVector::GetStringHeap(result)},
      _out{out} {}

  uint64_t Want() const noexcept { return _want; }

  IRS_FORCE_INLINE void Same(duckdb::idx_t i) noexcept { _out[i] = _slice; }

  IRS_FORCE_INLINE void Write(duckdb::idx_t i, std::string_view value) {
    if (const auto slice = OutputOf<ColumnOutput::Substring>(value, _args);
        slice != _slice) {
      Put(i, _strings.CopyBlob(slice));
    } else {
      Same(i);
    }
  }

  IRS_FORCE_INLINE bool Cut(duckdb::idx_t i, std::string_view head,
                            uint64_t want) {
    if (head.empty()) {
      Put(i, duckdb::string_t{});
      return true;
    }
    const auto slice = SliceOf(head, _args);
    if (!_args.ascii) {
      const uint64_t end =
        slice.empty() ? head.size() : slice.data() + slice.size() - head.data();
      if (end == head.size() && head.size() >= want) [[unlikely]] {
        _want = 2 * want;
        return false;
      }
      if (end < head.size()) {
        _want = end < _least ? _least : _want;
      }
    }
    Put(i, _strings.AddBlob(slice));
    return true;
  }

  template<typename Read>
  IRS_FORCE_INLINE void Cut(duckdb::idx_t i, uint64_t limit, Read&& read) {
    for (;;) {
      const auto want = _want;
      const std::string_view head = read(std::min(want, limit));
      if (Cut(i, head, want)) {
        return;
      }
    }
  }

 private:
  IRS_FORCE_INLINE void Put(duckdb::idx_t i, duckdb::string_t slice) noexcept {
    _slice = slice;
    _out[i] = slice;
  }

  OutputArgs _args;
  uint64_t _least;
  uint64_t _want;
  duckdb::StringHeap& _strings;
  duckdb::string_t* _out;
  duckdb::string_t _slice{};
};

template<uint64_t kExpansion, typename Decoder, typename Out>
std::string_view DecodeAfter(const Decoder& decoder, std::string_view prefix,
                             const char* in, uint64_t enc, Out& out) {
  const auto room = enc * kExpansion;
  auto* at = Reserve(out, prefix.size() + room);
  if (!prefix.empty()) {
    std::memcpy(at, prefix.data(), prefix.size());
  }
  const auto dec =
    enc == 0 ? 0 : decoder.Decode(in, enc, at + prefix.size(), room);
  if (dec > room) [[unlikely]] {
    ThrowCorrupted("text", "entry is inconsistent");
  }
  Release(out, room - dec);
  return {at, prefix.size() + dec};
}

struct EntryAt {
  uint32_t entry;
  duckdb::idx_t at;
};

uint64_t TouchedBytes(const Header& h, duckdb::const_data_ptr_t base,
                      std::span<const EntryAt> order);

uint64_t DistinctEntries(std::span<const EntryAt> order) noexcept;

struct HeapReference {
  std::weak_ptr<duckdb::AuxiliaryDataSet> target_weak;
  const duckdb::AuxiliaryDataSet* target = nullptr;
  const duckdb::AuxiliaryDataSet* source = nullptr;
};

void ReferenceOnce(HeapReference& reference, const duckdb::Vector& source,
                   duckdb::Vector& result);

inline constexpr uint64_t kFrameSlack = 64;

struct FrameBytes {
  explicit FrameBytes(uint32_t size)
    : data{std::make_unique_for_overwrite<char[]>(size + kFrameSlack)},
      size{size} {}

  std::unique_ptr<char[]> data;
  uint32_t size;
};

struct FrameReference final : duckdb::AuxiliaryDataHolder {
  explicit FrameReference(std::shared_ptr<const FrameBytes> frame) noexcept
    : frame{std::move(frame)} {}

  duckdb::idx_t GetAllocationSize() const final { return frame->size; }
  bool CertifiesImmutablePayloads() const final { return true; }

  std::shared_ptr<const FrameBytes> frame;
};

struct FrameLink {
  std::weak_ptr<duckdb::AuxiliaryDataSet> target_weak;
  const duckdb::AuxiliaryDataSet* target = nullptr;
  const FrameBytes* frame = nullptr;
};

void ReferenceFrame(FrameLink& link,
                    const std::shared_ptr<const FrameBytes>& frame,
                    duckdb::Vector& result);

template<typename Visit>
IRS_FORCE_INLINE void ForEachDecoded(const DecodedDictionary& decoded,
                                     std::span<const EntryAt> order,
                                     Visit&& visit) {
  const auto* values =
    duckdb::FlatVector::GetData<duckdb::string_t>(decoded.Dictionary()->data);
  for (size_t i = 0; i < order.size(); ++i) {
    if (i + kFetchAhead < order.size()) {
      __builtin_prefetch(values + order[i + kFetchAhead].entry);
    }
    visit(order[i].at, values[order[i].entry]);
  }
}

void EmitDecoded(const DecodedDictionary& decoded,
                 std::span<const EntryAt> order, duckdb::Vector& result,
                 HeapReference& reference);

duckdb::InsertionOrderPreservingMap<std::string> SegmentInfo(
  const ColumnSegment& segment);

}  // namespace irs::codecs::text
