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

#include <absl/functional/function_ref.h>

#ifdef __SSE2__
#include <emmintrin.h>
#endif

#include <algorithm>
#include <bit>
#include <cstdint>
#include <iresearch/common/serializer/read_stream.hpp>
#include <iresearch/common/serializer/write_stream.hpp>
#include <limits>
#include <span>

#include "iresearch/types.hpp"
#include "iresearch/utils/arena_allocator.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/small_vector.hpp"
#include "iresearch/utils/shared.hpp"
#include "iresearch/utils/string.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs::term_dict {

inline constexpr uint32_t kTrieFull = 4;
inline constexpr uint32_t kTrieDepth = 16;
inline constexpr uint32_t kTrieSpan = 48;
inline constexpr uint32_t kTrieMaxSpan = 1024;
inline constexpr uint32_t kNoNode = std::numeric_limits<uint32_t>::max();
inline constexpr uint32_t kNoLabel = 256;

inline constexpr byte_type kTrieTerminal = 1;
inline constexpr byte_type kTrieOpen = 2;
inline constexpr byte_type kTrieSeparator = 4;
inline constexpr byte_type kTrieTerm = 8;
inline constexpr uint32_t kDenseFanout = 16;

struct TrieDraft {
  struct Node {
    uint32_t child = kNoNode;
    uint32_t next = kNoNode;
    uint32_t edge = 0;
    uint32_t edge_size = 0;
    uint32_t seps = 0;
    byte_type label = 0;
    byte_type flags = 0;
  };

  explicit TrieDraft(ArenaAllocator& arena) noexcept
    : nodes{arena}, edges{arena} {}

  bytes_view chain;
  ArenaAppender<Node> nodes;
  ArenaAppender<byte_type> edges;
};

class PrefixTrie {
 public:
  class Children {
   public:
    Children() = default;
    explicit Children(const uint64_t* words, uint32_t word, uint64_t bits,
                      uint32_t node) noexcept
      : _words{words},
        _bits{bits},
        _word{word},
        _label{word * 64 + static_cast<uint32_t>(std::countr_zero(bits))},
        _node{node} {}
    explicit Children(const byte_type* at, const byte_type* end,
                      uint32_t node) noexcept
      : _at{at},
        _end{end},
        _label{at != end ? uint32_t{*at} : kNoLabel},
        _node{node} {}

    uint32_t Label() const noexcept { return _label; }
    uint32_t Node() const noexcept { return _node; }

    void Next() noexcept {
      ++_node;
      if (_words) {
        _bits &= _bits - 1;
        while (_bits == 0) {
          if (++_word == 4) {
            _label = kNoLabel;
            return;
          }
          _bits = _words[_word];
        }
        _label = _word * 64 + static_cast<uint32_t>(std::countr_zero(_bits));
        return;
      }
      _label = ++_at != _end ? uint32_t{*_at} : kNoLabel;
    }

   private:
    const uint64_t* _words = nullptr;
    const byte_type* _at = nullptr;
    const byte_type* _end = nullptr;
    uint64_t _bits = 0;
    uint32_t _word = 0;
    uint32_t _label = kNoLabel;
    uint32_t _node = kNoNode;
  };

  struct Range {
    uint32_t begin;
    uint32_t end;
  };

  struct Step {
    uint32_t node;
    uint32_t seps;
    uint32_t end;
    uint32_t depth;
  };

  struct Finger {
    explicit Finger(TrackedAllocator<> alloc)
      : steps{TrackedAllocator<Step>{alloc}},
        key{TrackedAllocator<byte_type>{alloc}} {}

    containers::TrackedSmallVector<Step, 32> steps;
    TrackedBstring key;
  };

  PrefixTrie() = default;
  PrefixTrie(TrieDraft&& draft, uint32_t separators,
             absl::FunctionRef<bytes_view(uint32_t)> separator,
             ArenaAllocator& arena);
  PrefixTrie(duckdb::ReadStream& in, ArenaAllocator& arena);

  void Write(duckdb::WriteStream& out) const;

  bool Empty() const noexcept { return _nodes == 0; }
  uint32_t Nodes() const noexcept { return _nodes; }
  uint32_t Separators() const noexcept { return _separators; }
  bytes_view Chain() const noexcept { return {_chain.data(), _chain.size()}; }
  bool Terminal(uint32_t node) const noexcept {
    return Bit(_node_words[node / 64].terminal, node);
  }
  bool Open(uint32_t node) const noexcept {
    return Bit(_node_words[node / 64].open, node);
  }
  bool Separator(uint32_t node) const noexcept {
    return Routed(node) && SeparatorAt(RouteOf(node));
  }
  struct Run {
    uint32_t first = 0;
    uint32_t base = 0;
  };

  struct Span {
    uint32_t seps;
    uint32_t end;
  };

  Run RunOf(uint32_t node, uint32_t seps) const noexcept {
    return {
      .first = ChildRange(node).begin,
      .base = seps + (Separator(node) ? 1 : 0),
    };
  }
  struct Spot {
    uint32_t seps;
    uint32_t end;
    uint32_t route;
    bool routed;
  };

  IRS_FORCE_INLINE Span SpanOf(Run run, uint32_t child) const noexcept {
    const auto reach = ReachOf(run.first, child);
    return {.seps = run.base + reach.before, .end = run.base + reach.end};
  }
  IRS_FORCE_INLINE Spot SpotOf(Run run, uint32_t child) const noexcept {
    const auto reach = ReachOf(run.first, child);
    return {
      .seps = run.base + reach.before,
      .end = run.base + reach.end,
      .route = reach.route,
      .routed = reach.routed,
    };
  }
  bool Separator(const Spot& spot) const noexcept {
    return spot.routed & SeparatorAt(spot.route);
  }
  bool Edged(const Spot& spot) const noexcept {
    return spot.routed & EdgedAt(spot.route);
  }
  Children ChildrenOf(uint32_t node, uint32_t from,
                      uint32_t& first) const noexcept {
    first = ChildRange(node).begin;
    return ChildrenOf(node, from);
  }
  bool Edged(uint32_t node) const noexcept {
    return Routed(node) && EdgedAt(RouteOf(node));
  }

  bytes_view Edge(uint32_t node) const noexcept {
    return Routed(node) ? EdgeAt(RouteOf(node)) : bytes_view{};
  }

  bool Leaf(uint32_t node) const noexcept {
    if (node < _dense) {
      const auto* words = DenseWords(node);
      return (words[0] | words[1] | words[2] | words[3]) == 0;
    }
    return !Inner(node - _dense);
  }

  Range ChildRange(uint32_t node) const noexcept {
    if (node < _dense) {
      const auto* words = DenseWords(node);
      const auto count = static_cast<uint32_t>(
        std::popcount(words[0]) + std::popcount(words[1]) +
        std::popcount(words[2]) + std::popcount(words[3]));
      return {_dense_first[node], _dense_first[node] + count};
    }
    const uint32_t sparse = node - _dense;
    if (!Inner(sparse)) {
      return {0, 0};
    }
    const uint32_t inner = InnerRank(sparse);
    return {_first[inner], _first[inner + 1]};
  }

  Children ChildrenOf(uint32_t node, uint32_t from) const noexcept {
    if (from > std::numeric_limits<byte_type>::max()) {
      return {};
    }
    if (node < _dense) {
      const auto* words = DenseWords(node);
      uint32_t word = from / 64;
      uint64_t bits = words[word] & (~uint64_t{0} << (from % 64));
      while (bits == 0) {
        if (++word == 4) {
          return {};
        }
        bits = words[word];
      }
      const uint32_t label =
        word * 64 + static_cast<uint32_t>(std::countr_zero(bits));
      return Children{words, word, bits, DenseChild(node, words, label)};
    }
    const uint32_t sparse = node - _dense;
    if (!Inner(sparse)) {
      return {};
    }
    const uint32_t inner = InnerRank(sparse);
    const auto* labels = _labels.data();
    const auto* begin = labels + (_first[inner] - _dense);
    const auto* end = labels + (_first[inner + 1] - _dense);
    const auto* at =
      begin + LabelsBelow(begin, static_cast<uint32_t>(end - begin), from);
    return Children{at, end, static_cast<uint32_t>(at - labels) + _dense};
  }

  uint32_t BlockOf(bytes_view key) const noexcept;
  uint32_t BlockHolding(bytes_view key) const noexcept;
  uint32_t BlockHolding(bytes_view key, Finger& finger) const noexcept;

  uint32_t ChildOf(uint32_t node, byte_type label) const noexcept {
    if (node < _dense) {
      const auto* words = DenseWords(node);
      if ((words[label / 64] >> (label % 64) & 1) == 0) {
        return kNoNode;
      }
      return DenseChild(node, words, label);
    }
    const auto children = ChildrenOf(node, label);
    return children.Label() == label ? children.Node() : kNoNode;
  }

  size_t MemoryBytes() const noexcept {
    return _dense_words.size_bytes() + _node_words.size_bytes() +
           _route_words.size_bytes() + _dense_first.size_bytes() +
           _first.size_bytes() + _edge_offsets.size_bytes() +
           _wide_ends.size_bytes() + _labels.size_bytes() + _ends.size_bytes() +
           _chain.size_bytes() + _edge_bytes.size_bytes() +
           _anchors.size_bytes();
  }

 private:
  static constexpr size_t kLabelPad = 16;
  static constexpr byte_type kWide = 0xFF;
  static constexpr uint32_t kIntoBits = 6;

  struct NodeWord {
    uint64_t inner;
    uint64_t routes;
    uint64_t terminal;
    uint64_t open;
    uint32_t inner_rank;
    uint32_t rank;
  };

  struct alignas(32) RouteWord {
    uint64_t separator;
    uint64_t edged;
    uint64_t wide;
    uint32_t edge_rank;
    uint32_t wide_rank;
  };

  struct Bitmaps {
    explicit Bitmaps(TrackedAllocator<> alloc)
      : inner{alloc},
        terminal{alloc},
        open{alloc},
        routes{alloc},
        separator{alloc},
        edged{alloc},
        wide{alloc} {}

    TrackedVector<uint64_t> inner;
    TrackedVector<uint64_t> terminal;
    TrackedVector<uint64_t> open;
    TrackedVector<uint64_t> routes;
    TrackedVector<uint64_t> separator;
    TrackedVector<uint64_t> edged;
    TrackedVector<uint64_t> wide;
  };

  void Pack(const Bitmaps& bits, ArenaAllocator& arena);
  bool Sized(const Bitmaps& bits) const noexcept;
  bool Valid(const Bitmaps& bits) const noexcept;

  struct Anchor {
    uint64_t chunk;
    uint32_t parent;
    uint32_t link;
    uint32_t seps;
    uint32_t end;

    uint32_t Node() const noexcept { return link >> kIntoBits; }
    uint32_t Into() const noexcept {
      return link & ((uint32_t{1} << kIntoBits) - 1);
    }
  };

  void BuildAnchors(ArenaAllocator& arena);
  const Anchor* FindAnchor(bytes_view key, size_t& depth) const noexcept;

  struct Reach {
    uint32_t before;
    uint32_t end;
    uint32_t route;
    bool routed;
  };

  static bool Bit(uint64_t word, uint32_t at) noexcept {
    return (word >> (at % 64) & 1) != 0;
  }
  static uint32_t Below(uint64_t word, uint32_t at) noexcept {
    const uint64_t mask = (uint64_t{1} << (at % 64)) - 1;
    return static_cast<uint32_t>(std::popcount(word & mask));
  }
  bool Inner(uint32_t sparse) const noexcept {
    const uint32_t node = sparse + _dense;
    return Bit(_node_words[node / 64].inner, node);
  }
  uint32_t InnerRank(uint32_t sparse) const noexcept {
    const uint32_t node = sparse + _dense;
    const auto& word = _node_words[node / 64];
    return word.inner_rank + Below(word.inner, node);
  }
  bool Routed(uint32_t node) const noexcept {
    return Bit(_node_words[node / 64].routes, node);
  }
  uint32_t RouteOf(uint32_t node) const noexcept {
    const auto& word = _node_words[node / 64];
    return word.rank + Below(word.routes, node);
  }
  bool SeparatorAt(uint32_t route) const noexcept {
    return Bit(_route_words[route / 64].separator, route);
  }
  bool EdgedAt(uint32_t route) const noexcept {
    return Bit(_route_words[route / 64].edged, route);
  }
  IRS_FORCE_INLINE uint32_t EndAt(uint32_t route) const noexcept {
    const byte_type end = _ends[route + 1];
    if (end != kWide) [[likely]] {
      return end;
    }
    const auto& word = _route_words[route / 64];
    return _wide_ends[word.wide_rank + Below(word.wide, route)];
  }
  bytes_view EdgeAt(uint32_t route) const noexcept {
    const auto& word = _route_words[route / 64];
    if (!Bit(word.edged, route)) {
      return {};
    }
    const uint32_t edge = word.edge_rank + Below(word.edged, route);
    return {_edge_bytes.data() + _edge_offsets[edge],
            _edge_offsets[edge + 1] - _edge_offsets[edge]};
  }
  IRS_FORCE_INLINE Reach ReachOf(uint32_t first, uint32_t node) const noexcept {
    SDB_ASSERT(first <= node);
    const auto& word = _node_words[node / 64];
    const uint64_t high = (uint64_t{1} << (node % 64)) - 1;
    const uint32_t route =
      word.rank + static_cast<uint32_t>(std::popcount(word.routes & high));
    const bool routed = Bit(word.routes, node);
    uint32_t earlier;
    if (first / 64 == node / 64) [[likely]] {
      const uint64_t low = (uint64_t{1} << (first % 64)) - 1;
      earlier = static_cast<uint32_t>(std::popcount(word.routes & high & ~low));
    } else {
      earlier = route - RouteOf(first);
    }
    const byte_type* ends = _ends.data() + route;
    uint32_t before = ends[0];
    uint32_t end = ends[1];
    if ((before == kWide) | (end == kWide)) [[unlikely]] {
      before = earlier != 0 ? EndAt(route - 1) : 0;
      end = routed ? EndAt(route) : before;
    } else {
      before &= uint32_t{0} - static_cast<uint32_t>(earlier != 0);
      const uint32_t taken = uint32_t{0} - static_cast<uint32_t>(routed);
      end = (end & taken) | (before & ~taken);
    }
    return {
      .before = before,
      .end = end,
      .route = route,
      .routed = routed,
    };
  }

  struct Found {
    uint32_t child;
    uint32_t next;
    uint32_t first;
  };

  IRS_FORCE_INLINE Found FindChild(uint32_t node,
                                   uint32_t label) const noexcept {
    if (node < _dense) {
      const auto* words = DenseWords(node);
      const uint32_t word = label / 64;
      const uint64_t bit = uint64_t{1} << (label % 64);
      uint32_t below = 0;
      for (uint32_t w = 0; w != word; ++w) {
        below += static_cast<uint32_t>(std::popcount(words[w]));
      }
      below += static_cast<uint32_t>(std::popcount(words[word] & (bit - 1)));
      uint64_t above = words[word] & ~(bit | (bit - 1));
      for (uint32_t w = word + 1; above == 0 && w != 4; ++w) {
        above = words[w];
      }
      const uint32_t first = _dense_first[node];
      const uint32_t at = first + below;
      if ((words[word] & bit) != 0) {
        return {
          .child = at,
          .next = above != 0 ? at + 1 : kNoNode,
          .first = first,
        };
      }
      return {
        .child = kNoNode,
        .next = above != 0 ? at : kNoNode,
        .first = first,
      };
    }
    const uint32_t sparse = node - _dense;
    if (!Inner(sparse)) {
      return {.child = kNoNode, .next = kNoNode, .first = kNoNode};
    }
    const uint32_t inner = InnerRank(sparse);
    const uint32_t begin = _first[inner];
    const uint32_t end = _first[inner + 1];
    const auto* labels = _labels.data();
    const uint32_t at =
      begin + LabelsBelow(labels + (begin - _dense), end - begin, label);
    if (at == end) {
      return {.child = kNoNode, .next = kNoNode, .first = begin};
    }
    if (labels[at - _dense] == label) {
      return {
        .child = at,
        .next = at + 1 != end ? at + 1 : kNoNode,
        .first = begin,
      };
    }
    return {.child = kNoNode, .next = at, .first = begin};
  }

  template<bool kExact>
  uint32_t Descend(bytes_view key, Finger* finger,
                   const Step* kept) const noexcept;
  template<bool kExact>
  uint32_t DescendFrom(bytes_view key, Step step,
                       Finger* finger) const noexcept;

  static uint32_t LabelsBelow(const byte_type* labels, uint32_t count,
                              uint32_t label) noexcept {
#ifdef __SSE2__
    const __m128i bias = _mm_set1_epi8(static_cast<char>(0x80));
    const __m128i probe = _mm_set1_epi8(static_cast<char>(label ^ 0x80));
    uint32_t below = 0;
    for (uint32_t at = 0; at < count; at += 16) {
      const __m128i values = _mm_xor_si128(
        _mm_loadu_si128(reinterpret_cast<const __m128i*>(labels + at)), bias);
      const uint32_t valid =
        count - at >= 16 ? 0xFFFF : (uint32_t{1} << (count - at)) - 1;
      const auto mask = static_cast<uint32_t>(
                          _mm_movemask_epi8(_mm_cmplt_epi8(values, probe))) &
                        valid;
      below += static_cast<uint32_t>(std::popcount(mask));
      if (mask != valid) {
        break;
      }
    }
    return below;
#else
    return static_cast<uint32_t>(
      std::lower_bound(labels, labels + count, static_cast<byte_type>(label)) -
      labels);
#endif
  }

  const uint64_t* DenseWords(uint32_t node) const noexcept {
    return _dense_words.data() + 4 * size_t{node};
  }
  uint32_t DenseChild(uint32_t node, const uint64_t* words,
                      uint32_t label) const noexcept {
    uint32_t below = 0;
    for (uint32_t word = 0; word != label / 64; ++word) {
      below += static_cast<uint32_t>(std::popcount(words[word]));
    }
    const uint64_t mask = (uint64_t{1} << (label % 64)) - 1;
    below += static_cast<uint32_t>(std::popcount(words[label / 64] & mask));
    return _dense_first[node] + below;
  }

  std::span<const uint64_t> _dense_words;
  std::span<const uint32_t> _dense_first;
  std::span<const byte_type> _chain;
  std::span<const byte_type> _labels;
  std::span<const uint32_t> _first;
  std::span<const NodeWord> _node_words;
  std::span<const byte_type> _ends;
  std::span<const RouteWord> _route_words;
  std::span<const uint32_t> _wide_ends;
  std::span<const uint32_t> _edge_offsets;
  std::span<const byte_type> _edge_bytes;
  std::span<const Anchor> _anchors;
  uint32_t _nodes = 0;
  uint32_t _dense = 0;
  uint32_t _separators = 0;
  uint32_t _anchor_first = 0;
  uint32_t _anchor_levels = 0;
};

class PrefixTrieBuilder {
 public:
  explicit PrefixTrieBuilder(TrackedAllocator<> alloc)
    : _nodes{alloc},
      _open{alloc},
      _window{alloc},
      _window_bytes{alloc},
      _first{alloc} {}

  void Add(bytes_view term);
  void SetSpan(uint32_t span) noexcept { _span = span; }
  TrieDraft Finish(ArenaAllocator& arena);
  void Reset() noexcept;

 private:
  struct Node {
    uint32_t first = kNoNode;
    uint32_t last = kNoNode;
    uint32_t next = kNoNode;
    uint32_t count = 0;
    uint32_t depth = 0;
    byte_type label = 0;
    bool terminal = false;
    bool expanded = false;
  };

  struct Recent {
    size_t origin = 0;
    size_t size = 0;
  };

  uint32_t AppendChild(uint32_t parent, byte_type label);
  void Expand(uint32_t node, size_t from, size_t to);
  void Descend(bytes_view term);
  bool Expands(const Node& node) const noexcept {
    return node.expanded || node.depth < _origin + kTrieFull;
  }
  bytes_view Stored(size_t slot) const noexcept;
  byte_type LabelAt(size_t slot, size_t depth) const noexcept;
  size_t SharedWithLast(bytes_view term, size_t shared) const noexcept;
  void Remember(bytes_view term);

  TrackedVector<Node> _nodes;
  TrackedVector<uint32_t> _open;
  TrackedVector<Recent> _window;
  TrackedVector<byte_type> _window_bytes;
  TrackedBstring _first;
  size_t _origin = 0;
  size_t _added = 0;
  uint32_t _span = kTrieSpan;
};

}  // namespace irs::term_dict
