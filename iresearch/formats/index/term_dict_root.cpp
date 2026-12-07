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

#include "iresearch/formats/index/term_dict_root.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <iterator>
#include <limits>

#include "iresearch/formats/index/term_dict_format.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/bytes_utils.hpp"
#include "iresearch/utils/lower_bound.hpp"
#include "iresearch/utils/simd.hpp"
#include "iresearch/utils/string_utils.hpp"

namespace irs::term_dict {
namespace {

constexpr size_t kInside = std::numeric_limits<size_t>::max();
constexpr uint64_t kMaxHead = std::numeric_limits<uint64_t>::max();

using simd::I64x2;
using simd::I64x4;
using simd::U64x8;

constexpr size_t kArtHeader = 3;
constexpr size_t kArtInline = sizeof(uint64_t);
constexpr uint64_t kArtLongPath = 0xFF;
constexpr uint32_t kArtLeaf = uint32_t{1} << 31;
constexpr uint32_t kArtLongRest = kArtInline + 1;
constexpr uint32_t kArtMissing = std::numeric_limits<uint32_t>::max();
constexpr byte_type kArtAbsent = 0x80;
constexpr uint32_t kArtSortedMax = 32;
constexpr uint32_t kArtDirect = 256;
constexpr std::array<uint32_t, 4> kArtCapacities{4, 16, 64, kArtDirect};

static_assert(absl::c_is_sorted(kArtCapacities));
static_assert(kArtCapacities.back() == kArtDirect);
static_assert(kArtCapacities.size() <= 8);
static_assert(absl::c_all_of(kArtCapacities, [](uint32_t capacity) {
  return capacity == kArtDirect || capacity < kArtAbsent;
}));

constexpr uint32_t ArtLabelWords(uint32_t capacity) noexcept {
  if (capacity == kArtDirect) {
    return 0;
  }
  if (capacity <= kArtSortedMax) {
    return (capacity + sizeof(uint64_t) - 1) / sizeof(uint64_t);
  }
  return 256 / sizeof(uint64_t);
}

template<size_t I = 0>
IRS_FORCE_INLINE void VisitArtKind(uint32_t kind, auto&& visitor) noexcept {
  if constexpr (I + 1 == kArtCapacities.size()) {
    visitor.template operator()<kArtCapacities[I]>();
  } else if (kind == I) {
    visitor.template operator()<kArtCapacities[I]>();
  } else {
    VisitArtKind<I + 1>(kind, visitor);
  }
}

template<uint32_t Words>
IRS_FORCE_INLINE uint32_t ArtRank(const uint64_t* words,
                                  byte_type label) noexcept {
  const auto lanes =
    simd::Load<simd::Vec<uint8_t, Words * sizeof(uint64_t)>>(words);
  const auto less = std::bit_cast<std::array<uint64_t, Words>>(lanes < label);
  uint32_t bits = 0;
  for (const uint64_t word : less) {
    bits += std::popcount(word);
  }
  return bits / 8;
}

struct ArtMeta {
  uint32_t depth;
  uint32_t fanout;
  uint32_t kind;
  bool terminal;
  uint8_t path;
};

uint64_t PackArtMeta(const ArtMeta& meta) noexcept {
  return meta.depth | uint64_t{meta.fanout} << 32 | uint64_t{meta.kind} << 48 |
         uint64_t{meta.terminal} << 51 | uint64_t{meta.path} << 56;
}

constexpr uint32_t ArtDepth(uint64_t meta) noexcept {
  return static_cast<uint32_t>(meta);
}

constexpr uint32_t ArtFanout(uint64_t meta) noexcept {
  return static_cast<uint32_t>(meta >> 32) & 0xFFFF;
}

constexpr uint32_t ArtKindOf(uint64_t meta) noexcept {
  return static_cast<uint32_t>(meta >> 48) & 7;
}

constexpr uint32_t ArtTerminal(uint64_t meta) noexcept {
  return static_cast<uint32_t>(meta >> 51) & 1;
}

constexpr uint64_t ArtPath(uint64_t meta) noexcept { return meta >> 56; }

IRS_FORCE_INLINE uint64_t LoadHead(const byte_type* p, size_t size) noexcept {
  if (size >= sizeof(uint64_t)) {
    return absl::big_endian::Load64(p);
  }
  if (size >= sizeof(uint32_t)) {
    return uint64_t{absl::big_endian::Load32(p)} << 32 |
           uint64_t{absl::big_endian::Load32(p + size - sizeof(uint32_t))}
             << (64 - 8 * size);
  }
  if (size >= sizeof(uint16_t)) {
    return uint64_t{absl::big_endian::Load16(p)} << 48 |
           uint64_t{absl::big_endian::Load16(p + size - sizeof(uint16_t))}
             << (64 - 8 * size);
  }
  return size == 0 ? 0 : uint64_t{*p} << 56;
}

IRS_FORCE_INLINE size_t CountNotAfter(const uint64_t* heads,
                                      uint64_t head) noexcept {
  U64x8 lanes;
  std::memcpy(&lanes, heads, sizeof(lanes));
  const auto mask = lanes <= head;
  const I64x4 four = __builtin_shufflevector(mask, mask, 0, 1, 2, 3) +
                     __builtin_shufflevector(mask, mask, 4, 5, 6, 7);
  const I64x2 two = __builtin_shufflevector(four, four, 0, 1) +
                    __builtin_shufflevector(four, four, 2, 3);
  return static_cast<size_t>(-(two[0] + two[1]));
}

bytes_view SharedPrefix(SeparatorsView separators) noexcept {
  const size_t count = SeparatorCount(separators);
  if (count == 0) {
    return {};
  }
  const auto first = SeparatorAt(separators, 0);
  return first.substr(
    0, CommonPrefixLength(first, SeparatorAt(separators, count - 1)));
}

bytes_view PrefixOf(SeparatorsView separators, uint32_t size) noexcept {
  return SeparatorCount(separators) == 0
           ? bytes_view{}
           : SeparatorAt(separators, 0).substr(0, size);
}

EytzingerRoot::Node* PlaceEytzinger(ArenaAllocator& arena, size_t count) {
  constexpr size_t kLine = 64;
  return static_cast<EytzingerRoot::Node*>(
    arena.AllocateAligned((count + 1) * sizeof(EytzingerRoot::Node), kLine));
}

struct ArtWords {
  TrackedVector<uint64_t> words;
  uint64_t visits = 0;
};

ArtWords BuildArt(SeparatorsView separators, TrackedAllocator<> alloc) {
  ArtWords art{.words = TrackedVector<uint64_t>{alloc}};
  auto& words = art.words;
  const size_t count = SeparatorCount(separators);
  if (count < 2) {
    return art;
  }
  const auto build = [&](this auto& self, size_t lo, size_t hi, size_t from,
                         size_t level) -> std::array<uint64_t, 2> {
    if (hi - lo == 1) {
      art.visits += level;
      const auto separator = SeparatorAt(separators, lo);
      const size_t rest = separator.size() - from;
      return {
        lo | uint64_t{kArtLeaf | std::min<uint32_t>(rest, kArtLongRest)} << 32,
        LoadHead(separator.data() + from, std::min(rest, kArtInline)),
      };
    }
    const auto first = SeparatorAt(separators, lo);
    const size_t depth =
      CommonPrefixLength(first, SeparatorAt(separators, hi - 1));
    const bool terminal = first.size() == depth;
    art.visits += terminal ? level + 1 : 0;
    std::array<uint32_t, 257> starts{};
    std::array<byte_type, 256> labels{};
    size_t fanout = 0;
    for (size_t i = lo + terminal; i != hi; ++fanout) {
      const byte_type label = SeparatorAt(separators, i)[depth];
      labels[fanout] = label;
      starts[fanout] = static_cast<uint32_t>(i);
      while (i != hi && SeparatorAt(separators, i)[depth] == label) {
        ++i;
      }
    }
    starts[fanout] = static_cast<uint32_t>(hi);
    const auto kind = static_cast<uint32_t>(
      absl::c_lower_bound(kArtCapacities, fanout) - kArtCapacities.begin());
    const uint32_t capacity = kArtCapacities[kind];
    const size_t table = ArtLabelWords(capacity);
    const size_t slots = capacity == kArtDirect ? 256 : fanout;
    const size_t at = words.size();
    const size_t children = at + kArtHeader + table;
    words.resize(children + 2 * slots);
    const size_t path = depth - from;
    words[at] = lo | uint64_t{hi} << 32;
    words[at + 1] = PackArtMeta({
      .depth = static_cast<uint32_t>(depth),
      .fanout = static_cast<uint32_t>(fanout),
      .kind = kind,
      .terminal = terminal,
      .path = static_cast<uint8_t>(path <= kArtInline ? path : kArtLongPath),
    });
    words[at + 2] =
      path <= kArtInline ? LoadHead(first.data() + from, path) : 0;
    auto* map = reinterpret_cast<byte_type*>(words.data() + at + kArtHeader);
    if (capacity <= kArtSortedMax) {
      std::memset(map, 0xFF, table * sizeof(uint64_t));
      std::memcpy(map, labels.data(), fanout);
    } else if (capacity != kArtDirect) {
      for (size_t label = 0, rank = 0; label != 256; ++label) {
        const bool present = rank != fanout && labels[rank] == label;
        map[label] = static_cast<byte_type>(present ? rank : rank | kArtAbsent);
        rank += present;
      }
    }
    for (size_t k = 0; k != fanout; ++k) {
      const auto child = self(starts[k], starts[k + 1], depth + 1, level + 1);
      const size_t slot = capacity == kArtDirect ? labels[k] : k;
      words[children + 2 * slot] = child[0];
      words[children + 2 * slot + 1] = child[1];
    }
    if (capacity == kArtDirect) {
      uint64_t next = hi;
      for (size_t label = 256, rank = fanout; label-- != 0;) {
        if (rank != 0 && labels[rank - 1] == label) {
          next = starts[--rank];
          continue;
        }
        words[children + 2 * label] = next | uint64_t{kArtMissing} << 32;
      }
    }
    return {lo | uint64_t{at} << 32, 0};
  };
  build(0, count, 0, 0);
  return art;
}

std::span<const uint64_t> Kept(ArenaAllocator& arena,
                               std::span<const uint64_t> words) {
  if (words.empty()) {
    return {};
  }
  auto* kept = arena.Allocate<uint64_t>(words.size());
  absl::c_copy(words, kept);
  return {kept, words.size()};
}

}  // namespace

EytzingerRoot::EytzingerRoot(SeparatorsView separators, ArenaAllocator& arena)
  : SeparatorRoot{separators},
    _prefix{SharedPrefix(_separators)},
    _count{SeparatorCount(_separators)} {
  const size_t count = _count;
  auto* nodes = PlaceEytzinger(arena, count);
  _nodes = nodes;
  size_t next = 0;
  const auto fill = [&](this auto& self,
                        size_t k) -> std::pair<size_t, size_t> {
    if (k > count) {
      return {next, next};
    }
    const auto left = self(2 * k);
    const size_t rank = next++;
    const auto right = self(2 * k + 1);
    const size_t lo = left.first;
    const size_t hi = right.second;
    size_t skip = _prefix.size();
    if (lo != 0 && hi != count) {
      skip = CommonPrefixLength(SeparatorAt(_separators, lo - 1),
                                SeparatorAt(_separators, hi));
    }
    skip = std::min<size_t>(skip, std::numeric_limits<uint32_t>::max());
    nodes[k] = Node{
      .head = HeadAt(SeparatorAt(_separators, rank), skip),
      .skip = static_cast<uint32_t>(skip),
      .rank = static_cast<uint32_t>(rank),
    };
    return {lo, hi};
  };
  fill(1);
  SDB_ASSERT(next == count);
}

EytzingerRoot::EytzingerRoot(SeparatorsView separators, duckdb::ReadStream& in,
                             ArenaAllocator& arena)
  : SeparatorRoot{separators},
    _prefix{PrefixOf(separators, in.Read<uint32_t>())},
    _count{SeparatorCount(separators)} {
  auto* nodes = PlaceEytzinger(arena, _count);
  in.ReadData(reinterpret_cast<duckdb::data_ptr_t>(nodes),
              (_count + 1) * sizeof(Node));
  _nodes = nodes;
}

void EytzingerRoot::Write(duckdb::WriteStream& out) const {
  out.Write<uint32_t>(static_cast<uint32_t>(_prefix.size()));
  out.WriteData(reinterpret_cast<duckdb::const_data_ptr_t>(_nodes),
                (_count + 1) * sizeof(Node));
}

IRS_FORCE_INLINE bool EytzingerRoot::NotAfter(const Node& node,
                                              Probe key) const noexcept {
  SDB_ASSERT(node.skip <= key.size);
  const auto head = absl::big_endian::Load64(key.data + node.skip);
  if (node.head != head) {
    return node.head < head;
  }
  return SeparatorAt(_separators, node.rank) <= KeyOf(key);
}

IRS_FORCE_INLINE size_t EytzingerRoot::Outside(bytes_view key) const noexcept {
  if (key.starts_with(_prefix)) {
    return kInside;
  }
  return key < bytes_view{_prefix} ? 0 : _count;
}

IRS_FORCE_INLINE size_t EytzingerRoot::Resolve(size_t k) const noexcept {
  k >>= std::countr_one(k) + 1;
  return k == 0 ? SeparatorCount(_separators) : _nodes[k].rank;
}

size_t EytzingerRoot::Find(Probe key) const noexcept {
  if (const auto outside = Outside(KeyOf(key)); outside != kInside) {
    return outside;
  }
  size_t k = 1;
  while (k <= _count) {
    __builtin_prefetch(_nodes + 4 * k);
    k = 2 * k + (NotAfter(_nodes[k], key) ? 1 : 0);
  }
  return Resolve(k);
}

size_t EytzingerRoot::FindFrom(size_t from, Probe key) const noexcept {
  return GallopIndex(from, SeparatorCount(_separators), [&](size_t i) {
    return SeparatorAt(_separators, i) <= KeyOf(key);
  });
}

std::vector<size_t> TreeRoot::LevelSizes(size_t count) {
  std::vector<size_t> sizes{
    std::max<size_t>(1, (count + kFanout - 1) / kFanout)};
  while (sizes.back() != 1) {
    sizes.push_back((sizes.back() + kFanout - 1) / kFanout);
  }
  return sizes;
}

TreeRoot::TreeRoot(SeparatorsView separators, ArenaAllocator& arena)
  : SeparatorRoot{separators},
    _prefix{SharedPrefix(_separators)},
    _count{SeparatorCount(_separators)} {
  const auto sizes = LevelSizes(_count);
  const size_t height = sizes.size();
  const std::span<size_t> levels{arena.Allocate<size_t>(height), height};
  size_t total = 0;
  for (size_t level = 0; level != height; ++level) {
    levels[level] = total;
    total += sizes[height - 1 - level];
  }
  _leaves = levels.back();
  const std::span<Node> nodes{arena.Allocate<Node>(total + 1), total + 1};
  for (auto& node : nodes) {
    std::fill_n(node.heads, kFanout, kMaxHead);
  }
  auto* heads = reinterpret_cast<uint64_t*>(nodes.data() + _leaves);
  for (size_t i = 0; i != _count; ++i) {
    heads[i] = HeadAt(SeparatorAt(_separators, i), _prefix.size());
  }
  for (size_t level = height - 1; level != 0; --level) {
    const size_t children = sizes[height - 1 - level];
    for (size_t child = 0; child != children; ++child) {
      nodes[levels[level - 1] + child / kFanout].heads[child % kFanout] =
        nodes[levels[level] + child].heads[0];
    }
  }
  _nodes = nodes;
  _levels = levels;
}

TreeRoot::TreeRoot(SeparatorsView separators, duckdb::ReadStream& in,
                   ArenaAllocator& arena)
  : SeparatorRoot{separators},
    _prefix{PrefixOf(separators, in.Read<uint32_t>())},
    _count{SeparatorCount(separators)} {
  static_assert(sizeof(size_t) == sizeof(uint64_t));
  _nodes = ReadSpan<Node>(in, arena);
  _levels = ReadSpan<size_t>(in, arena);
  _leaves = _levels.back();
}

void TreeRoot::Write(duckdb::WriteStream& out) const {
  out.Write<uint32_t>(static_cast<uint32_t>(_prefix.size()));
  WriteArray(out, _nodes);
  WriteArray(out, _levels);
}

TreeRoot::Located TreeRoot::Locate(bytes_view key) const noexcept {
  const size_t prefix = _prefix.size();
  if (prefix != 0) {
    const size_t shared = std::min(prefix, key.size());
    if (const int c =
          shared == 0 ? 0 : std::memcmp(key.data(), _prefix.data(), shared);
        c != 0) {
      return {.head = 0, .outside = c < 0 ? 0 : _count};
    }
    if (key.size() < prefix) {
      return {.head = 0, .outside = 0};
    }
  }
  return {
    .head = LoadHead(key.data() + prefix, key.size() - prefix),
    .outside = kInside,
  };
}

size_t TreeRoot::Descend(uint64_t head) const noexcept {
  SDB_ASSERT(head != kMaxHead);
  size_t node = 0;
  for (size_t level = 0; level + 1 != _levels.size(); ++level) {
    const size_t count =
      CountNotAfter(_nodes[_levels[level] + node].heads, head);
    if (count == 0) {
      return 0;
    }
    node = node * kFanout + count - 1;
  }
  return node * kFanout + CountNotAfter(_nodes[_leaves + node].heads, head);
}

size_t TreeRoot::Resolve(size_t from, size_t upper, uint64_t head,
                         bytes_view key) const noexcept {
  const auto* heads = Heads();
  if (upper == from || heads[upper - 1] != head) {
    return upper;
  }
  const size_t lower =
    PartitionIndex(from, upper, [&](size_t i) { return heads[i] < head; });
  return PartitionIndex(
    lower, upper, [&](size_t i) { return SeparatorAt(_separators, i) <= key; });
}

size_t TreeRoot::Find(Probe probe) const noexcept {
  const auto key = KeyOf(probe);
  const auto located = Locate(key);
  if (located.outside != kInside) {
    return located.outside;
  }
  const size_t upper =
    located.head == kMaxHead ? _count : Descend(located.head);
  return Resolve(0, upper, located.head, key);
}

size_t TreeRoot::FindFrom(size_t from, Probe probe) const noexcept {
  if (from >= _count) {
    return from;
  }
  const auto key = KeyOf(probe);
  const auto located = Locate(key);
  if (located.outside != kInside) {
    return std::max(from, located.outside);
  }
  size_t upper = _count;
  if (located.head != kMaxHead) {
    const auto* heads = Heads();
    upper = from + CountNotAfter(heads + from, located.head);
    if (upper == from + kFanout) {
      upper = GallopIndex(upper, _count,
                          [&](size_t i) { return heads[i] <= located.head; });
    }
  }
  return Resolve(from, upper, located.head, key);
}

bool TreeRoot::NotAfter(size_t block, Probe probe) const noexcept {
  SDB_ASSERT(block != 0 && block <= _count);
  const auto key = KeyOf(probe);
  const auto located = Locate(key);
  if (located.outside != kInside) {
    return located.outside != 0;
  }
  const uint64_t head = Heads()[block - 1];
  if (head != located.head) {
    return head < located.head;
  }
  return SeparatorAt(_separators, block - 1) <= key;
}

ArtRoot::ArtRoot(SeparatorsView separators, ArenaAllocator& arena)
  : ArtRoot{separators,
            Kept(arena, BuildArt(separators, arena.Account()).words)} {}

ArtRoot::ArtRoot(SeparatorsView separators, duckdb::ReadStream& in,
                 ArenaAllocator& arena)
  : SeparatorRoot{separators}, _words{ReadSpan<uint64_t>(in, arena)} {}

void ArtRoot::Write(duckdb::WriteStream& out) const { WriteArray(out, _words); }

IRS_FORCE_INLINE size_t ArtRoot::Leaf(const uint64_t* child, size_t depth,
                                      bytes_view key) const noexcept {
  const auto first = static_cast<uint32_t>(child[0]);
  const auto rest = static_cast<uint32_t>(child[0] >> 32) & ~kArtLeaf;
  const size_t from = depth + 1;
  const size_t tail = key.size() - from;
  const uint64_t head = LoadHead(key.data() + from, std::min(tail, kArtInline));
  if (head != child[1]) {
    return head > child[1] ? first + 1 : first;
  }
  if (rest != kArtLongRest) {
    return rest <= tail ? first + 1 : first;
  }
  return SeparatorAt(_separators, first).substr(from) <= key.substr(from)
           ? first + 1
           : first;
}

size_t ArtRoot::Find(Probe probe) const noexcept {
  const auto key = KeyOf(probe);
  if (_words.empty()) {
    const size_t count = SeparatorCount(_separators);
    return count != 0 && SeparatorAt(_separators, 0) <= key ? 1 : 0;
  }
  const uint64_t* words = _words.data();
  size_t at = 0;
  size_t from = 0;
  for (;;) {
    const uint64_t* node = words + at;
    const auto first = static_cast<uint32_t>(node[0]);
    const auto end = static_cast<uint32_t>(node[0] >> 32);
    const uint64_t meta = node[1];
    const auto depth = ArtDepth(meta);
    if (from != depth) {
      const size_t shared = std::min<size_t>(depth, key.size());
      if (ArtPath(meta) != kArtLongPath) {
        const uint64_t head =
          shared > from ? LoadHead(key.data() + from, shared - from) : 0;
        if (head != node[2]) {
          return head < node[2] ? first : end;
        }
      } else if (from < shared) {
        const auto separator = SeparatorAt(_separators, first);
        if (const int c = std::memcmp(key.data() + from,
                                      separator.data() + from, shared - from);
            c != 0) {
          return c < 0 ? first : end;
        }
      }
    }
    if (key.size() <= depth) {
      return key.size() < depth ? first : first + ArtTerminal(meta);
    }
    const byte_type label = key[depth];
    const auto fanout = ArtFanout(meta);
    const uint64_t* children = node + kArtHeader;
    uint32_t slot = label;
    bool found = true;
    VisitArtKind(ArtKindOf(meta), [&]<uint32_t Capacity> {
      const auto* map = reinterpret_cast<const byte_type*>(children);
      if constexpr (Capacity <= kArtSortedMax) {
        slot = ArtRank<ArtLabelWords(Capacity)>(children, label);
        found = slot != fanout && map[slot] == label;
      } else if constexpr (Capacity != kArtDirect) {
        slot = map[label] & ~kArtAbsent;
        found = (map[label] & kArtAbsent) == 0;
      }
      children += ArtLabelWords(Capacity);
    });
    if (!found) {
      return slot == fanout ? end : static_cast<uint32_t>(children[2 * slot]);
    }
    const uint64_t* child = children + 2 * slot;
    const auto ref = static_cast<uint32_t>(child[0] >> 32);
    if (ref >= kArtLeaf) {
      if (ref == kArtMissing) {
        return static_cast<uint32_t>(child[0]);
      }
      return Leaf(child, depth, key);
    }
    at = ref;
    from = depth + 1;
  }
}

Root::Root(SeparatorsView separators, bool fixed, ArenaAllocator& arena) {
  const size_t count = SeparatorCount(separators);
  if (fixed) {
    if (const auto art = BuildArt(separators, arena.Account());
        2 * art.visits <= TreeRoot::Height(count) * count) {
      _root.emplace<ArtRoot>(separators, Kept(arena, art.words));
      return;
    }
  }
  size_t ties = 0;
  if (count > 1) {
    const size_t skip = SharedPrefix(separators).size();
    uint64_t last = HeadAt(SeparatorAt(separators, 0), skip);
    for (size_t i = 1; i != count; ++i) {
      const uint64_t head = HeadAt(SeparatorAt(separators, i), skip);
      ties += head == last ? 1 : 0;
      last = head;
    }
  }
  if (2 * ties > count) {
    _root.emplace<EytzingerRoot>(separators, arena);
  } else {
    _root.emplace<TreeRoot>(separators, arena);
  }
}

Root::Root(SeparatorsView separators, duckdb::ReadStream& in,
           ArenaAllocator& arena) {
  switch (in.Read<uint8_t>()) {
    case 0:
      _root.emplace<TreeRoot>(separators, in, arena);
      break;
    case 1:
      _root.emplace<EytzingerRoot>(separators, in, arena);
      break;
    default:
      _root.emplace<ArtRoot>(separators, in, arena);
      break;
  }
}

void Root::Write(duckdb::WriteStream& out) const {
  out.Write<uint8_t>(static_cast<uint8_t>(_root.index()));
  std::visit([&](const auto& root) { root.Write(out); }, _root);
}

}  // namespace irs::term_dict
