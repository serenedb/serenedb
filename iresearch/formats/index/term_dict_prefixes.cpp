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

#include "iresearch/formats/index/term_dict_prefixes.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>

#include <array>
#include <bit>
#include <iterator>
#include <utility>

#include "iresearch/formats/index/term_dict_format.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/bytes_utils.hpp"

namespace irs::term_dict {
namespace {

constexpr size_t kWindow = kTrieMaxSpan + 1;
constexpr uint32_t kAnchorStride = sizeof(uint64_t);
constexpr uint32_t kAnchorLevels = 8;
constexpr uint32_t kAnchorReach = kAnchorStride * kAnchorLevels;
constexpr uint32_t kAnchorMinSeparators = 2;
constexpr uint32_t kRootAnchor = kNoNode - 1;

template<typename T>
std::span<T> Placed(ArenaAllocator& arena, size_t count) {
  return {arena.Allocate<T>(count), count};
}

template<typename T>
std::span<T> Zeroed(ArenaAllocator& arena, size_t count) {
  const auto values = Placed<T>(arena, count);
  absl::c_fill(values, T{});
  return values;
}

template<typename T>
std::span<const T> Copied(ArenaAllocator& arena, std::span<const T> from) {
  const auto values = Placed<T>(arena, from.size());
  absl::c_copy(from, values.begin());
  return values;
}

std::span<const byte_type> ReadPadded(duckdb::ReadStream& in,
                                      ArenaAllocator& arena, size_t before,
                                      size_t after) {
  const auto size = in.Read<uint64_t>();
  const auto bytes = Zeroed<byte_type>(arena, before + size + after);
  if (size != 0) {
    in.ReadData(bytes.data() + before, size);
  }
  return bytes;
}

IRS_FORCE_INLINE uint64_t AnchorHash(uint64_t hash, uint64_t chunk) noexcept {
  hash = (hash ^ chunk) * 0x9E3779B97F4A7C15ULL;
  hash ^= hash >> 29;
  hash *= 0xBF58476D1CE4E5B9ULL;
  return hash ^ (hash >> 32);
}

IRS_FORCE_INLINE uint64_t AnchorChunk(const byte_type* key,
                                      uint32_t level) noexcept {
  return absl::little_endian::Load64(key + size_t{level} * kAnchorStride);
}

IRS_FORCE_INLINE uint32_t AnchorSlot(uint64_t hash, size_t slots) noexcept {
  return static_cast<uint32_t>((static_cast<unsigned __int128>(hash) * slots) >>
                               64);
}

IRS_FORCE_INLINE size_t Mismatch(bytes_view lhs, bytes_view rhs) noexcept {
  const size_t size = std::min(lhs.size(), rhs.size());
  size_t at = 0;
  for (; at + sizeof(uint64_t) <= size; at += sizeof(uint64_t)) {
    const uint64_t diff = absl::little_endian::Load64(lhs.data() + at) ^
                          absl::little_endian::Load64(rhs.data() + at);
    if (diff != 0) {
      return at + static_cast<size_t>(std::countr_zero(diff)) / 8;
    }
  }
  while (at != size && lhs[at] == rhs[at]) {
    ++at;
  }
  return at;
}

void SetBit(TrackedVector<uint64_t>& bits, uint32_t at) noexcept {
  bits[at / 64] |= uint64_t{1} << (at % 64);
}

struct Draft {
  bytes_view chain;
  TrackedBstring edges;
  TrackedVector<TrieDraft::Node> nodes;
};

void MergeSeparators(Draft& draft, uint32_t count,
                     absl::FunctionRef<bytes_view(uint32_t)> separator) {
  auto& nodes = draft.nodes;
  const bytes_view chain = draft.chain;
  TrackedVector<uint32_t> path(1, 0, nodes.get_allocator());
  bytes_view previous;
  for (uint32_t i = 0; i != count; ++i) {
    const auto full = separator(i);
    SDB_ASSERT(full.size() > chain.size() && full.starts_with(chain));
    const auto term = full.substr(chain.size());
    const size_t lcp = i == 0 ? 0 : CommonPrefixLength(previous, term);
    SDB_ASSERT(i == 0 || lcp < term.size());
    path.resize(std::min(path.size(), lcp + 1));
    for (size_t depth = path.size() - 1; depth != term.size(); ++depth) {
      const uint32_t parent = path[depth];
      const byte_type label = term[depth];
      uint32_t before = kNoNode;
      uint32_t child = nodes[parent].child;
      while (child != kNoNode && nodes[child].label < label) {
        before = child;
        child = nodes[child].next;
      }
      if (child == kNoNode || nodes[child].label != label) {
        SDB_ASSERT((nodes[parent].flags & kTrieOpen) != 0 ||
                   nodes[parent].child == kNoNode);
        const auto created = static_cast<uint32_t>(nodes.size());
        nodes.push_back({.next = child, .label = label, .flags = kTrieOpen});
        if (before == kNoNode) {
          nodes[parent].child = created;
        } else {
          nodes[before].next = created;
        }
        nodes[parent].flags |= kTrieOpen;
        child = created;
      }
      path.push_back(child);
    }
    nodes[path.back()].flags |= kTrieSeparator;
    previous = term;
  }
}

void CountSeparators(Draft& draft, [[maybe_unused]] uint32_t count) {
  auto& nodes = draft.nodes;
  uint32_t seps = 0;
  TrackedVector<uint32_t> stack(1, 0, nodes.get_allocator());
  TrackedVector<uint32_t> children{nodes.get_allocator()};
  while (!stack.empty()) {
    const auto node = stack.back();
    stack.pop_back();
    nodes[node].seps = seps;
    if ((nodes[node].flags & kTrieSeparator) != 0) {
      ++seps;
    }
    children.clear();
    for (auto child = nodes[node].child; child != kNoNode;
         child = nodes[child].next) {
      children.push_back(child);
    }
    stack.insert(stack.end(), children.rbegin(), children.rend());
  }
  SDB_ASSERT(seps == count);
}

void CompressEdges(Draft& draft) {
  auto& nodes = draft.nodes;
  TrackedVector<uint32_t> stack(1, 0, nodes.get_allocator());
  while (!stack.empty()) {
    const auto node = stack.back();
    stack.pop_back();
    for (;;) {
      auto& n = nodes[node];
      if ((n.flags & (kTrieTerm | kTrieSeparator)) != 0 || n.child == kNoNode) {
        break;
      }
      const auto& c = nodes[n.child];
      if (c.next != kNoNode || (c.flags & kTrieTerm) != 0) {
        break;
      }
      SDB_ASSERT(c.edge_size == 0 && c.seps == n.seps);
      if (n.edge_size == 0) {
        n.edge = static_cast<uint32_t>(draft.edges.size());
      }
      SDB_ASSERT(n.edge + n.edge_size == draft.edges.size());
      draft.edges.push_back(c.label);
      ++n.edge_size;
      n.flags |= c.flags & kTrieSeparator;
      n.child = c.child;
    }
    for (auto child = nodes[node].child; child != kNoNode;
         child = nodes[child].next) {
      stack.push_back(child);
    }
  }
}

template<typename Word>
void WriteUnpacked(duckdb::WriteStream& out, std::span<const Word> words,
                   uint64_t Word::* field) {
  out.Write<uint64_t>(words.size());
  for (const auto& word : words) {
    out.Write<uint64_t>(word.*field);
  }
}

}  // namespace

PrefixTrie::PrefixTrie(const TrieDraft& draft, uint32_t separators,
                       absl::FunctionRef<bytes_view(uint32_t)> separator,
                       ArenaAllocator& arena) {
  SDB_ASSERT(!draft.nodes.empty());
  const auto alloc = arena.Account();
  Draft work{
    .chain = draft.chain,
    .edges = TrackedBstring{alloc},
    .nodes = TrackedVector<TrieDraft::Node>(draft.nodes.begin(),
                                            draft.nodes.end(), alloc),
  };
  MergeSeparators(work, separators, separator);
  CountSeparators(work, separators);
  CompressEdges(work);
  _chain = draft.chain;
  _separators = separators;

  const auto& nodes = work.nodes;
  TrackedVector<uint32_t> order(1, 0, alloc);
  TrackedVector<uint32_t> levels(1, 0, alloc);
  TrackedVector<uint32_t> first{alloc};
  order.reserve(nodes.size());
  levels.reserve(nodes.size());
  first.reserve(nodes.size() + 1);
  for (size_t at = 0; at != order.size(); ++at) {
    first.push_back(static_cast<uint32_t>(order.size()));
    for (auto child = nodes[order[at]].child; child != kNoNode;
         child = nodes[child].next) {
      order.push_back(child);
      levels.push_back(levels[at] + 1);
    }
  }
  const auto count = static_cast<uint32_t>(order.size());
  first.push_back(count);

  uint32_t dense = 0;
  while (dense != count) {
    uint32_t level_end = dense;
    uint64_t children = 0;
    while (level_end != count && levels[level_end] == levels[dense]) {
      children += first[level_end + 1] - first[level_end];
      ++level_end;
    }
    if (children < uint64_t{kDenseFanout} * (level_end - dense)) {
      break;
    }
    dense = level_end;
  }

  _nodes = count;
  _dense = dense;
  const auto dense_words = Zeroed<uint64_t>(arena, 4 * size_t{dense});
  const auto dense_first = Placed<uint32_t>(arena, dense);
  for (uint32_t node = 0; node != dense; ++node) {
    dense_first[node] = first[node];
    auto* words = dense_words.data() + 4 * size_t{node};
    for (auto child = first[node]; child != first[node + 1]; ++child) {
      const byte_type label = nodes[order[child]].label;
      words[label / 64] |= uint64_t{1} << (label % 64);
    }
  }
  _dense_words = dense_words;
  _dense_first = dense_first;
  const uint32_t sparse = count - dense;
  Bitmaps bits{alloc};
  const auto labels = Zeroed<byte_type>(arena, sparse + kLabelPad);
  TrackedVector<uint32_t> inner_first{alloc};
  bits.inner.assign((size_t{sparse} + 63) / 64, 0);
  for (uint32_t at = 0; at != sparse; ++at) {
    const uint32_t node = dense + at;
    labels[at] = nodes[order[node]].label;
    if (first[node + 1] != first[node]) {
      SetBit(bits.inner, at);
      inner_first.push_back(first[node]);
    }
  }
  inner_first.push_back(count);
  _labels = labels;
  _first = Copied<uint32_t>(arena, inner_first);

  const size_t words = (size_t{count} + 63) / 64;
  bits.terminal.assign(words, 0);
  bits.open.assign(words, 0);
  bits.routes.assign(words, 0);
  TrackedVector<uint32_t> below(count, 0, alloc);
  uint32_t routes = 0;
  for (uint32_t node = count; node-- != 0;) {
    const auto& n = nodes[order[node]];
    uint32_t sum = (n.flags & kTrieSeparator) != 0 ? 1 : 0;
    for (auto child = first[node]; child != first[node + 1]; ++child) {
      sum += below[child];
    }
    below[node] = sum;
    SDB_ASSERT(sum != 0 || n.edge_size == 0);
    if (sum != 0) {
      SetBit(bits.routes, node);
      ++routes;
    }
  }
  SDB_ASSERT(count == 0 || below[0] == separators);
  TrackedVector<uint32_t> ends(count, 0, alloc);
  for (uint32_t node = 0; node != count; ++node) {
    uint32_t end = 0;
    for (auto child = first[node]; child != first[node + 1]; ++child) {
      end += below[child];
      ends[child] = end;
    }
  }
  const size_t route_words = size_t{routes} / 64 + 1;
  const std::span route_ends{arena.Allocate<byte_type>(size_t{routes} + 2),
                             size_t{routes} + 2};
  size_t route_count = 0;
  route_ends[route_count++] = 0;
  bits.wide.assign(route_words, 0);
  bits.separator.assign(route_words, 0);
  bits.edged.assign(route_words, 0);
  TrackedVector<uint32_t> wide_ends{alloc};
  TrackedVector<uint32_t> edge_offsets(1, 0, alloc);
  TrackedBstring edge_bytes{alloc};
  for (uint32_t node = 0; node != count; ++node) {
    const auto& n = nodes[order[node]];
    if ((n.flags & kTrieTerminal) != 0) {
      SetBit(bits.terminal, node);
    }
    if ((n.flags & kTrieOpen) != 0) {
      SetBit(bits.open, node);
    }
    if (below[node] == 0) {
      continue;
    }
    const auto route = static_cast<uint32_t>(route_count - 1);
    if (ends[node] < kWide) {
      route_ends[route_count++] = static_cast<byte_type>(ends[node]);
    } else {
      route_ends[route_count++] = kWide;
      SetBit(bits.wide, route);
      wide_ends.push_back(ends[node]);
    }
    if ((n.flags & kTrieSeparator) != 0) {
      SetBit(bits.separator, route);
    }
    if (n.edge_size != 0) {
      SetBit(bits.edged, route);
      edge_bytes.append(bytes_view{work.edges}.substr(n.edge, n.edge_size));
      edge_offsets.push_back(static_cast<uint32_t>(edge_bytes.size()));
    }
  }
  route_ends[route_count++] = 0;
  SDB_ASSERT(route_count == route_ends.size());
  _ends = route_ends;
  _wide_ends = Copied<uint32_t>(arena, wide_ends);
  _edge_offsets = Copied<uint32_t>(arena, edge_offsets);
  _edge_bytes = Copied<byte_type>(arena, edge_bytes);
  SDB_ASSERT(Valid(bits));
  Pack(bits, arena);
  BuildAnchors(arena);
}

void PrefixTrie::Pack(const Bitmaps& bits, ArenaAllocator& arena) {
  TrackedVector<uint64_t> inner(bits.routes.size(), 0, arena.Account());
  for (uint32_t sparse = 0; sparse != _nodes - _dense; ++sparse) {
    if (Bit(bits.inner[sparse / 64], sparse)) {
      const uint32_t node = sparse + _dense;
      inner[node / 64] |= uint64_t{1} << (node % 64);
    }
  }
  const auto node_words = Placed<NodeWord>(arena, bits.routes.size());
  uint32_t rank = 0;
  uint32_t inner_rank = 0;
  for (size_t at = 0; at != bits.routes.size(); ++at) {
    node_words[at] = {
      .inner = inner[at],
      .routes = bits.routes[at],
      .terminal = bits.terminal[at],
      .open = bits.open[at],
      .inner_rank = inner_rank,
      .rank = rank,
    };
    inner_rank += static_cast<uint32_t>(std::popcount(inner[at]));
    rank += static_cast<uint32_t>(std::popcount(bits.routes[at]));
  }
  _node_words = node_words;
  const auto route_words = Placed<RouteWord>(arena, bits.separator.size());
  uint32_t edge_rank = 0;
  uint32_t wide_rank = 0;
  for (size_t at = 0; at != bits.separator.size(); ++at) {
    route_words[at] = {
      .separator = bits.separator[at],
      .edged = bits.edged[at],
      .wide = bits.wide[at],
      .edge_rank = edge_rank,
      .wide_rank = wide_rank,
    };
    edge_rank += static_cast<uint32_t>(std::popcount(bits.edged[at]));
    wide_rank += static_cast<uint32_t>(std::popcount(bits.wide[at]));
  }
  _route_words = route_words;
}

bool PrefixTrie::Sized(const Bitmaps& bits) const noexcept {
  const auto words = [](size_t count) { return (count + 63) / 64; };
  const auto count_bits = [](const TrackedVector<uint64_t>& v) {
    size_t n = 0;
    for (const auto w : v) {
      n += static_cast<size_t>(std::popcount(w));
    }
    return n;
  };
  const auto tail_clear = [](const TrackedVector<uint64_t>& v, size_t count) {
    return count % 64 == 0 || v.empty() || (v.back() >> (count % 64)) == 0;
  };
  if (_nodes == 0 || _dense > _nodes ||
      _nodes >= std::numeric_limits<uint32_t>::max() / 2) {
    return false;
  }
  const size_t sparse = _nodes - _dense;
  if (_dense_words.size() != 4 * size_t{_dense} ||
      _dense_first.size() != _dense || _labels.size() != sparse + kLabelPad ||
      bits.inner.size() != words(sparse) || !tail_clear(bits.inner, sparse) ||
      _first.size() != count_bits(bits.inner) + 1 ||
      bits.terminal.size() != words(_nodes) ||
      bits.open.size() != words(_nodes) ||
      bits.routes.size() != words(_nodes) ||
      !tail_clear(bits.terminal, _nodes) || !tail_clear(bits.open, _nodes) ||
      !tail_clear(bits.routes, _nodes)) {
    return false;
  }
  const size_t routes = count_bits(bits.routes);
  const size_t route_words = routes / 64 + 1;
  if (_ends.size() != routes + 2 || bits.separator.size() != route_words ||
      bits.edged.size() != route_words || bits.wide.size() != route_words ||
      !tail_clear(bits.separator, routes) || !tail_clear(bits.edged, routes) ||
      !tail_clear(bits.wide, routes) ||
      _wide_ends.size() != count_bits(bits.wide) ||
      _edge_offsets.size() != count_bits(bits.edged) + 1 ||
      _edge_offsets.front() != 0 ||
      _edge_offsets.back() != _edge_bytes.size() || _ends.front() != 0 ||
      _ends.back() != 0) {
    return false;
  }
  return true;
}

bool PrefixTrie::Valid(const Bitmaps& bits) const noexcept {
  const auto bit = [](const TrackedVector<uint64_t>& v, size_t at) {
    return (v[at / 64] >> (at % 64) & 1) != 0;
  };
  if (!Sized(bits)) {
    return false;
  }
  for (size_t i = 1; i != _edge_offsets.size(); ++i) {
    if (_edge_offsets[i] <= _edge_offsets[i - 1]) {
      return false;
    }
  }
  const TrackedAllocator<> alloc = bits.inner.get_allocator();
  TrackedVector<uint32_t> begins(_nodes, alloc);
  TrackedVector<uint32_t> counts(_nodes, alloc);
  uint32_t next = 1;
  size_t inner = 0;
  for (uint32_t node = 0; node != _nodes; ++node) {
    uint32_t begin = next;
    uint32_t count = 0;
    if (node < _dense) {
      const auto* w = _dense_words.data() + 4 * size_t{node};
      count = static_cast<uint32_t>(std::popcount(w[0]) + std::popcount(w[1]) +
                                    std::popcount(w[2]) + std::popcount(w[3]));
      begin = _dense_first[node];
    } else if (bit(bits.inner, node - _dense)) {
      begin = _first[inner];
      if (_first[inner + 1] <= begin) {
        return false;
      }
      count = _first[inner + 1] - begin;
      ++inner;
      for (uint32_t child = begin + 1; child < begin + count; ++child) {
        if (child >= _nodes ||
            _labels[child - _dense] <= _labels[child - 1 - _dense]) {
          return false;
        }
      }
    }
    if (begin != next || (count != 0 && begin <= node) ||
        uint64_t{begin} + count > _nodes) {
      return false;
    }
    begins[node] = begin;
    counts[node] = count;
    next = begin + count;
  }
  if (next != _nodes) {
    return false;
  }
  TrackedVector<uint32_t> below(_nodes, 0, alloc);
  TrackedVector<uint32_t> route_of(_nodes, 0, alloc);
  for (uint32_t node = 0, route = 0; node != _nodes; ++node) {
    route_of[node] = route;
    route += bit(bits.routes, node) ? 1 : 0;
  }
  for (uint32_t node = _nodes; node-- != 0;) {
    const bool routed = bit(bits.routes, node);
    uint64_t sum = routed && bit(bits.separator, route_of[node]) ? 1 : 0;
    for (uint32_t child = begins[node]; child != begins[node] + counts[node];
         ++child) {
      sum += below[child];
    }
    if (sum > _separators || (sum != 0) != routed) {
      return false;
    }
    below[node] = static_cast<uint32_t>(sum);
  }
  if (below[0] != _separators ||
      (bit(bits.routes, 0) &&
       (bit(bits.edged, 0) || bit(bits.wide, 0) || _ends[1] != 0))) {
    return false;
  }
  for (uint32_t node = 0, wide = 0; node != _nodes; ++node) {
    uint32_t end = 0;
    for (uint32_t child = begins[node]; child != begins[node] + counts[node];
         ++child) {
      end += below[child];
      if (!bit(bits.routes, child)) {
        continue;
      }
      const uint32_t route = route_of[child];
      const byte_type stored = _ends[route + 1];
      const bool is_wide = bit(bits.wide, route);
      if (is_wide != (stored == kWide) ||
          (is_wide ? _wide_ends[wide++] != end : stored != end)) {
        return false;
      }
    }
  }
  return true;
}

void PrefixTrie::BuildAnchors(ArenaAllocator& arena) {
  _anchors = {};
  _anchor_levels = 0;
  _anchor_first = static_cast<uint32_t>(_chain.size() / kAnchorStride);
  if (Empty() || _anchor_first >= kAnchorLevels ||
      _nodes >= (kNoNode >> kIntoBits)) {
    return;
  }
  std::array<byte_type, kAnchorReach> path{};
  std::copy(_chain.begin(), _chain.end(), path.begin());
  std::array<uint64_t, kAnchorLevels> hashes{};
  std::array<uint32_t, kAnchorLevels> parents{};
  uint64_t hash = 0;
  for (uint32_t level = 0; level != _anchor_first; ++level) {
    hash = AnchorHash(hash, AnchorChunk(path.data(), level));
    hashes[level] = hash;
  }
  const auto alloc = arena.Account();
  TrackedVector<Anchor> found{alloc};
  TrackedVector<uint64_t> found_hashes{alloc};
  const auto visit = [&](this const auto& self, uint32_t node, size_t start,
                         uint32_t seps, uint32_t end) -> void {
    SDB_ASSERT(end - seps >= kAnchorMinSeparators && start <= kAnchorReach);
    const auto edge = Edge(node);
    const size_t depth = start + edge.size();
    std::copy_n(edge.begin(), std::min(edge.size(), kAnchorReach - start),
                path.begin() + start);
    for (uint32_t level = _anchor_first; level != kAnchorLevels; ++level) {
      const size_t at = size_t{level + 1} * kAnchorStride;
      if (at < start) {
        continue;
      }
      if (at > depth) {
        break;
      }
      const uint64_t chunk = AnchorChunk(path.data(), level);
      hashes[level] = AnchorHash(level == 0 ? 0 : hashes[level - 1], chunk);
      SDB_ASSERT(at - start < (size_t{1} << kIntoBits));
      parents[level] = static_cast<uint32_t>(found.size());
      found.push_back({
        .chunk = chunk,
        .parent = level == _anchor_first ? kRootAnchor : parents[level - 1],
        .link = node << kIntoBits | static_cast<uint32_t>(at - start),
        .seps = seps,
        .end = end,
      });
      found_hashes.push_back(hashes[level]);
      _anchor_levels = std::max(_anchor_levels, level + 1);
    }
    if (depth >= kAnchorReach) {
      return;
    }
    const auto run = RunOf(node, seps);
    for (auto children = ChildrenOf(node, 0); children.Label() != kNoLabel;) {
      const uint32_t child = children.Node();
      const auto label = static_cast<byte_type>(children.Label());
      children.Next();
      const auto span = SpanOf(run, child);
      SDB_ASSERT(children.Label() != kNoLabel || span.end == end);
      if (span.end - span.seps < kAnchorMinSeparators) {
        continue;
      }
      path[depth] = label;
      self(child, depth + 1, span.seps, span.end);
    }
  };
  if (_separators >= kAnchorMinSeparators) {
    visit(0, _chain.size(), 0, _separators);
  }
  if (found.empty()) {
    return;
  }
  const auto anchors =
    Placed<Anchor>(arena, found.size() + found.size() / 2 + 1);
  absl::c_fill(
    anchors,
    Anchor{.chunk = 0, .parent = 0, .link = kNoNode, .seps = 0, .end = 0});
  TrackedVector<uint32_t> slots(found.size(), alloc);
  for (size_t i = 0; i != found.size(); ++i) {
    auto anchor = found[i];
    if (anchor.parent != kRootAnchor) {
      anchor.parent = slots[anchor.parent];
    }
    uint32_t slot = AnchorSlot(found_hashes[i], anchors.size());
    while (anchors[slot].link != kNoNode) {
      slot = slot + 1 == anchors.size() ? 0 : slot + 1;
    }
    anchors[slot] = anchor;
    slots[i] = slot;
  }
  _anchors = anchors;
}

const PrefixTrie::Anchor* PrefixTrie::FindAnchor(bytes_view key,
                                                 size_t& depth) const noexcept {
  const auto levels = std::min<uint32_t>(
    _anchor_levels, static_cast<uint32_t>(key.size() / kAnchorStride));
  if (levels <= _anchor_first) {
    return nullptr;
  }
  const Anchor* anchors = _anchors.data();
  const size_t slots = _anchors.size();
  std::array<uint32_t, kAnchorLevels> at;
  uint64_t hash = 0;
  for (uint32_t level = 0; level != levels; ++level) {
    hash = AnchorHash(hash, AnchorChunk(key.data(), level));
    at[level] = AnchorSlot(hash, slots);
    __builtin_prefetch(anchors + at[level]);
  }
  const Anchor* hit = nullptr;
  uint32_t parent = kRootAnchor;
  for (uint32_t level = _anchor_first; level != levels; ++level) {
    const uint64_t chunk = AnchorChunk(key.data(), level);
    uint32_t slot = at[level];
    while (anchors[slot].link != kNoNode &&
           (anchors[slot].chunk != chunk || anchors[slot].parent != parent)) {
      slot = slot + 1 == slots ? 0 : static_cast<uint32_t>(slot + 1);
    }
    if (anchors[slot].link == kNoNode) {
      break;
    }
    hit = anchors + slot;
    parent = slot;
    depth = size_t{level + 1} * kAnchorStride;
  }
  return hit;
}

template<bool kExact>
uint32_t PrefixTrie::DescendFrom(bytes_view key, Step step,
                                 Finger* finger) const noexcept {
  auto [node, seps, end, depth] = step;
  if (seps == end) {
    return seps;
  }
  uint32_t self = seps + (Separator(node) ? 1 : 0);
  for (;;) {
    if (depth == key.size()) {
      if (kExact && !Open(node) && !Terminal(node)) {
        return kNoBlock;
      }
      return self;
    }
    const auto found = FindChild(node, key[depth]);
    if (found.child == kNoNode) {
      if (kExact && !Open(node)) {
        return kNoBlock;
      }
      return found.next != kNoNode
               ? self + ReachOf(found.first, found.next).before
               : end;
    }
    const uint32_t child = found.child;
    const auto reach = ReachOf(found.first, child);
    const uint32_t child_seps = self + reach.before;
    if (!reach.routed) {
      SDB_ASSERT(found.next != kNoNode || child_seps == end);
      return child_seps;
    }
    const uint32_t route = reach.route;
    const uint32_t child_end = self + reach.end;
    SDB_ASSERT(found.next != kNoNode || child_end == end);
    ++depth;
    if (const auto edge = EdgeAt(route); !edge.empty()) {
      const auto rest = key.substr(depth);
      const size_t common = Mismatch(rest, edge);
      if (common != edge.size()) {
        const bool below = common == rest.size() || rest[common] < edge[common];
        return below ? child_seps : child_end;
      }
      depth += static_cast<uint32_t>(common);
    }
    node = child;
    seps = child_seps;
    end = child_end;
    self = seps + (SeparatorAt(route) ? 1 : 0);
    if (finger) {
      finger->steps.push_back({node, seps, end, depth});
    }
  }
}

template<bool kExact>
uint32_t PrefixTrie::Descend(bytes_view key, Finger* finger,
                             const Step* kept) const noexcept {
  const size_t chain = _chain.size();
  if (const size_t common = Mismatch(key, Chain()); common != chain) {
    if constexpr (kExact) {
      return kNoBlock;
    }
    const bool below = common == key.size() || key[common] < _chain[common];
    return below ? 0 : _separators;
  }
  Step step{
    .node = 0,
    .seps = 0,
    .end = _separators,
    .depth = static_cast<uint32_t>(chain),
  };
  size_t at = 0;
  const auto* anchor = FindAnchor(key, at);
  if (kept && kept->depth >= at) {
    return DescendFrom<kExact>(key, *kept, finger);
  }
  if (finger) {
    finger->steps.clear();
  }
  if (anchor) {
    step.node = anchor->Node();
    step.seps = anchor->seps;
    step.end = anchor->end;
    const auto edge = Edge(step.node).substr(anchor->Into());
    const auto rest = key.substr(at);
    const size_t common = Mismatch(rest, edge);
    if (common != edge.size()) {
      const bool below = common == rest.size() || rest[common] < edge[common];
      return below ? step.seps : step.end;
    }
    step.depth = static_cast<uint32_t>(at + edge.size());
  }
  if (finger) {
    finger->steps.push_back(step);
  }
  return DescendFrom<kExact>(key, step, finger);
}

uint32_t PrefixTrie::BlockOf(bytes_view key) const noexcept {
  return Descend<false>(key, nullptr, nullptr);
}

uint32_t PrefixTrie::BlockHolding(bytes_view key) const noexcept {
  return Descend<true>(key, nullptr, nullptr);
}

uint32_t PrefixTrie::BlockHolding(bytes_view key,
                                  Finger& finger) const noexcept {
  const size_t shared = Mismatch(bytes_view{finger.key}, key);
  finger.key.assign(key);
  auto& steps = finger.steps;
  const size_t recorded = steps.size();
  while (!steps.empty() && steps.back().depth > shared) {
    steps.pop_back();
  }
  if (!steps.empty() && steps.size() == recorded) {
    return DescendFrom<true>(key, steps.back(), &finger);
  }
  return Descend<true>(key, &finger, steps.empty() ? nullptr : &steps.back());
}

PrefixTrie::PrefixTrie(duckdb::ReadStream& in, ArenaAllocator& arena) {
  _nodes = in.Read<uint32_t>();
  _dense = in.Read<uint32_t>();
  _separators = in.Read<uint32_t>();
  _dense_words = ReadSpan<uint64_t>(in, arena);
  _dense_first = ReadSpan<uint32_t>(in, arena);
  _chain = ReadSpan<byte_type>(in, arena);
  _labels = ReadPadded(in, arena, 0, kLabelPad);
  Bitmaps bits{arena.Account()};
  ReadArray(in, bits.inner);
  _first = ReadSpan<uint32_t>(in, arena);
  ReadArray(in, bits.terminal);
  ReadArray(in, bits.open);
  ReadArray(in, bits.routes);
  _ends = ReadPadded(in, arena, 1, 1);
  ReadArray(in, bits.wide);
  _wide_ends = ReadSpan<uint32_t>(in, arena);
  ReadArray(in, bits.separator);
  ReadArray(in, bits.edged);
  _edge_offsets = ReadSpan<uint32_t>(in, arena);
  _edge_bytes = ReadSpan<byte_type>(in, arena);
  if (!Sized(bits)) {
    Corrupted("trie");
  }
  SDB_ASSERT(Valid(bits));
  Pack(bits, arena);
  BuildAnchors(arena);
}

void PrefixTrie::Write(duckdb::WriteStream& out) const {
  out.Write<uint32_t>(_nodes);
  out.Write<uint32_t>(_dense);
  out.Write<uint32_t>(_separators);
  WriteArray(out, _dense_words);
  WriteArray(out, _dense_first);
  WriteArray(out, _chain);
  WriteArray(out, _labels.first(_labels.size() - kLabelPad));
  const uint32_t sparse = _nodes - _dense;
  out.Write<uint64_t>((size_t{sparse} + 63) / 64);
  for (uint32_t from = 0; from < sparse; from += 64) {
    uint64_t word = 0;
    for (uint32_t at = from; at != std::min(sparse, from + 64); ++at) {
      if (Inner(at)) {
        word |= uint64_t{1} << (at - from);
      }
    }
    out.Write<uint64_t>(word);
  }
  WriteArray(out, _first);
  WriteUnpacked(out, _node_words, &NodeWord::terminal);
  WriteUnpacked(out, _node_words, &NodeWord::open);
  WriteUnpacked(out, _node_words, &NodeWord::routes);
  WriteArray(out, _ends.subspan(1, _ends.size() - 2));
  WriteUnpacked(out, _route_words, &RouteWord::wide);
  WriteArray(out, _wide_ends);
  WriteUnpacked(out, _route_words, &RouteWord::separator);
  WriteUnpacked(out, _route_words, &RouteWord::edged);
  WriteArray(out, _edge_offsets);
  WriteArray(out, _edge_bytes);
}

uint32_t PrefixTrieBuilder::AppendChild(uint32_t parent, byte_type label) {
  SDB_ASSERT(_nodes[parent].last == kNoNode ||
             _nodes[_nodes[parent].last].label < label);
  const auto child = static_cast<uint32_t>(_nodes.size());
  _nodes.push_back({
    .depth = _nodes[parent].depth + 1,
    .label = label,
  });
  auto& node = _nodes[parent];
  if (node.last == kNoNode) {
    node.first = child;
  } else {
    _nodes[node.last].next = child;
  }
  node.last = child;
  return child;
}

void PrefixTrieBuilder::Expand(uint32_t node, size_t from, size_t to) {
  SDB_ASSERT(from <= to && to - from <= kWindow);
  _nodes[node].expanded = true;
  const size_t depth = _nodes[node].depth;
  uint32_t child = kNoNode;
  size_t child_from = 0;
  const auto close = [&](size_t child_to) {
    if (child != kNoNode && _nodes[child].count > _span &&
        _nodes[child].depth < _origin + kTrieDepth) {
      Expand(child, child_from, child_to);
    }
  };
  for (size_t i = from; i != to; ++i) {
    const size_t slot = i % kWindow;
    const size_t size = _window[slot].size;
    if (size == depth) {
      _nodes[node].terminal = true;
      continue;
    }
    const byte_type label = LabelAt(slot, depth);
    if (child == kNoNode || _nodes[child].label != label) {
      close(i);
      child = AppendChild(node, label);
      child_from = i;
    }
    ++_nodes[child].count;
    if (size == depth + 1) {
      _nodes[child].terminal = true;
    }
  }
  close(to);
}

bytes_view PrefixTrieBuilder::Stored(size_t slot) const noexcept {
  const auto& recent = _window[slot];
  return {_window_bytes.data() + slot * kTrieDepth,
          std::min(recent.size - recent.origin, size_t{kTrieDepth})};
}

byte_type PrefixTrieBuilder::LabelAt(size_t slot, size_t depth) const noexcept {
  const size_t origin = _window[slot].origin;
  if (depth < origin) {
    return _first[depth];
  }
  SDB_ASSERT(depth - origin < kTrieDepth && depth < _window[slot].size);
  return _window_bytes[slot * kTrieDepth + depth - origin];
}

size_t PrefixTrieBuilder::SharedWithLast(bytes_view term,
                                         size_t shared) const noexcept {
  const size_t slot = (_added - 1) % kWindow;
  const size_t origin = _window[slot].origin;
  if (shared < origin) {
    return shared;
  }
  return origin + CommonPrefixLength(Stored(slot), term.substr(origin));
}

void PrefixTrieBuilder::Remember(bytes_view term) {
  const size_t slot = _added % kWindow;
  SDB_ASSERT(_origin <= term.size());
  _window[slot] = {.origin = _origin, .size = term.size()};
  const auto stored = term.substr(_origin, kTrieDepth);
  absl::c_copy(stored, _window_bytes.begin() + slot * kTrieDepth);
}

void PrefixTrieBuilder::Descend(bytes_view term) {
  for (;;) {
    const uint32_t node = _open.back();
    const size_t depth = _nodes[node].depth;
    if (depth == term.size()) {
      _nodes[node].terminal = true;
      return;
    }
    if (!Expands(_nodes[node])) {
      return;
    }
    const byte_type label = term[depth];
    uint32_t child = _nodes[node].last;
    if (child == kNoNode || _nodes[child].label != label) {
      child = AppendChild(node, label);
    }
    _open.push_back(child);
  }
}

void PrefixTrieBuilder::Add(bytes_view term) {
  if (_nodes.empty()) {
    _nodes.push_back({.expanded = true});
    _open.assign(1, 0);
    _window.resize(kWindow);
    _window_bytes.resize(kWindow * kTrieDepth);
  }
  size_t lcp = 0;
  if (_added != 0) {
    const size_t shared =
      CommonPrefixLength(bytes_view{_first.data(), _first.size()}, term);
    lcp = SharedWithLast(term, shared);
    _origin = std::min(_origin, shared);
  } else {
    _first.assign(term.begin(), term.end());
    _origin = term.size();
  }
  Remember(term);
  ++_added;
  _open.resize(std::min(_open.size(), lcp + 1));
  Descend(term);
  for (size_t at = 0; at != _open.size(); ++at) {
    auto& node = _nodes[_open[at]];
    ++node.count;
    if (!Expands(node) && node.count > _span &&
        node.depth < _origin + kTrieDepth) {
      Expand(_open[at], _added - node.count, _added);
      _open.resize(at + 1);
      Descend(term);
      break;
    }
  }
}

TrieDraft PrefixTrieBuilder::Finish(ArenaAllocator& arena) {
  if (_nodes.empty()) {
    return {};
  }
  const auto chain =
    Copied<byte_type>(arena, bytes_view{_first.data(), _origin});
  uint32_t root = 0;
  for (const auto label : chain) {
    root = _nodes[root].first;
    SDB_ASSERT(root != kNoNode && _nodes[root].label == label &&
               _nodes[root].next == kNoNode);
  }
  const auto inner = [&](const Node& node) {
    const size_t depth = node.depth - chain.size();
    return node.first != kNoNode &&
           (depth < kTrieFull ||
            (node.count > kTrieSpan && depth < kTrieDepth));
  };
  ArenaAppender<TrieDraft::Node> nodes{arena};
  nodes.emplace_back();
  struct Pending {
    uint32_t from;
    uint32_t to;
  };
  TrackedVector<Pending> stack{_nodes.get_allocator()};
  stack.push_back({.from = root, .to = 0});
  while (!stack.empty()) {
    const auto [from, to] = stack.back();
    stack.pop_back();
    const auto& node = _nodes[from];
    byte_type flags = kTrieTerm;
    if (node.terminal) {
      flags |= kTrieTerminal;
    }
    if (!inner(node)) {
      if (node.count > (node.terminal ? 1U : 0U)) {
        flags |= kTrieOpen;
      }
      nodes.View()[to].flags = flags;
      continue;
    }
    nodes.View()[to].flags = flags;
    uint32_t previous = kNoNode;
    for (auto child = node.first; child != kNoNode;
         child = _nodes[child].next) {
      const auto id = static_cast<uint32_t>(nodes.size());
      nodes.push_back({.label = _nodes[child].label});
      if (previous == kNoNode) {
        nodes.View()[to].child = id;
      } else {
        nodes.View()[previous].next = id;
      }
      previous = id;
      stack.push_back({.from = child, .to = id});
    }
  }
  TrieDraft draft{
    .chain = {chain.data(), chain.size()},
    .nodes = nodes.Finish(),
  };
  Reset();
  return draft;
}

void PrefixTrieBuilder::Reset() noexcept {
  _nodes.clear();
  _open.clear();
  _window.clear();
  _window_bytes.clear();
  _first.clear();
  _origin = 0;
  _added = 0;
}

}  // namespace irs::term_dict
