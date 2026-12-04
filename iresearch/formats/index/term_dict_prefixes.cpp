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

void SetBit(std::vector<uint64_t>& bits, uint32_t at) noexcept {
  bits[at / 64] |= uint64_t{1} << (at % 64);
}

std::vector<uint32_t> Ranks(const std::vector<uint64_t>& bits) {
  std::vector<uint32_t> ranks(bits.size());
  uint32_t rank = 0;
  for (size_t word = 0; word != bits.size(); ++word) {
    ranks[word] = rank;
    rank += static_cast<uint32_t>(std::popcount(bits[word]));
  }
  return ranks;
}

void MergeSeparators(TrieDraft& draft, uint32_t count,
                     absl::FunctionRef<bytes_view(uint32_t)> separator) {
  auto& nodes = draft.nodes;
  const bytes_view chain{draft.chain};
  std::vector<uint32_t> path{0};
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

void CountSeparators(TrieDraft& draft, [[maybe_unused]] uint32_t count) {
  auto& nodes = draft.nodes;
  uint32_t seps = 0;
  std::vector<uint32_t> stack{0};
  std::vector<uint32_t> children;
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

void CompressEdges(TrieDraft& draft) {
  auto& nodes = draft.nodes;
  std::vector<uint32_t> stack{0};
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

}  // namespace

PrefixTrie::PrefixTrie(TrieDraft draft, uint32_t separators,
                       absl::FunctionRef<bytes_view(uint32_t)> separator) {
  SDB_ASSERT(!draft.nodes.empty());
  MergeSeparators(draft, separators, separator);
  CountSeparators(draft, separators);
  CompressEdges(draft);
  _chain = std::move(draft.chain);
  _separators = separators;

  const auto& nodes = draft.nodes;
  std::vector<uint32_t> order{0};
  std::vector<uint32_t> levels{0};
  std::vector<uint32_t> first;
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
  _dense_words.assign(4 * size_t{dense}, 0);
  _dense_first.resize(dense);
  for (uint32_t node = 0; node != dense; ++node) {
    _dense_first[node] = first[node];
    auto* words = _dense_words.data() + 4 * size_t{node};
    for (auto child = first[node]; child != first[node + 1]; ++child) {
      const byte_type label = nodes[order[child]].label;
      words[label / 64] |= uint64_t{1} << (label % 64);
    }
  }
  const uint32_t sparse = count - dense;
  _labels.assign(sparse + kLabelPad, 0);
  _inner.assign((size_t{sparse} + 63) / 64, 0);
  for (uint32_t at = 0; at != sparse; ++at) {
    const uint32_t node = dense + at;
    _labels[at] = nodes[order[node]].label;
    if (first[node + 1] != first[node]) {
      SetBit(_inner, at);
      _first.push_back(first[node]);
    }
  }
  _first.push_back(count);
  _inner_rank = Ranks(_inner);

  const size_t words = (size_t{count} + 63) / 64;
  _terminal.assign(words, 0);
  _open.assign(words, 0);
  _routes.assign(words, RouteWord{.bits = 0, .rank = 0});
  std::vector<uint32_t> below(count, 0);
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
      _routes[node / 64].bits |= uint64_t{1} << (node % 64);
      ++routes;
    }
  }
  SDB_ASSERT(count == 0 || below[0] == separators);
  std::vector<uint32_t> ends(count, 0);
  for (uint32_t node = 0; node != count; ++node) {
    uint32_t end = 0;
    for (auto child = first[node]; child != first[node + 1]; ++child) {
      end += below[child];
      ends[child] = end;
    }
  }
  const size_t route_words = size_t{routes} / 64 + 1;
  _ends.reserve(size_t{routes} + 2);
  _ends.push_back(0);
  _wide.assign(route_words, 0);
  _separator.assign(route_words, 0);
  _edged.assign(route_words, 0);
  _edge_offsets.assign(1, 0);
  for (uint32_t node = 0; node != count; ++node) {
    const auto& n = nodes[order[node]];
    if ((n.flags & kTrieTerminal) != 0) {
      SetBit(_terminal, node);
    }
    if ((n.flags & kTrieOpen) != 0) {
      SetBit(_open, node);
    }
    if (below[node] == 0) {
      continue;
    }
    const auto route = static_cast<uint32_t>(_ends.size() - 1);
    if (ends[node] < kWide) {
      _ends.push_back(static_cast<byte_type>(ends[node]));
    } else {
      _ends.push_back(kWide);
      SetBit(_wide, route);
      _wide_ends.push_back(ends[node]);
    }
    if ((n.flags & kTrieSeparator) != 0) {
      SetBit(_separator, route);
    }
    if (n.edge_size != 0) {
      SetBit(_edged, route);
      _edge_bytes.append(bytes_view{draft.edges}.substr(n.edge, n.edge_size));
      _edge_offsets.push_back(static_cast<uint32_t>(_edge_bytes.size()));
    }
  }
  _ends.push_back(0);
  _wide_ends.shrink_to_fit();
  _first.shrink_to_fit();
  _edge_offsets.shrink_to_fit();
  _edge_bytes.shrink_to_fit();
  IndexRoutes();
  BuildAnchors();
}

void PrefixTrie::IndexRoutes() {
  _wide_rank = Ranks(_wide);
  _edge_rank = Ranks(_edged);
  _edged_nodes.assign(_routes.size(), 0);
  uint32_t rank = 0;
  for (size_t at = 0; at != _routes.size(); ++at) {
    auto& word = _routes[at];
    word.rank = rank;
    for (uint64_t bits = word.bits; bits != 0; bits &= bits - 1, ++rank) {
      if (Bit(_edged, rank)) {
        _edged_nodes[at] |= bits & (~bits + 1);
      }
    }
  }
}

void PrefixTrie::BuildAnchors() {
  _anchors.clear();
  _anchor_levels = 0;
  _anchor_first = static_cast<uint32_t>(_chain.size() / kAnchorStride);
  if (Empty() || _anchor_first >= kAnchorLevels ||
      _nodes >= (kNoNode >> kIntoBits)) {
    return;
  }
  bstring path{_chain};
  std::array<uint64_t, kAnchorLevels> hashes{};
  std::array<uint32_t, kAnchorLevels> slots{};
  uint64_t hash = 0;
  for (uint32_t level = 0; level != _anchor_first; ++level) {
    hash = AnchorHash(hash, AnchorChunk(path.data(), level));
    hashes[level] = hash;
  }
  size_t count = 0;
  const auto visit = [&](this const auto& self, uint32_t node, size_t start,
                         uint32_t seps, uint32_t end, bool place) -> void {
    path.resize(start);
    path.append(Edge(node));
    const size_t depth = path.size();
    if (end - seps < kAnchorMinSeparators) {
      return;
    }
    for (uint32_t level = _anchor_first; level != kAnchorLevels; ++level) {
      const size_t at = size_t{level + 1} * kAnchorStride;
      if (at < start) {
        continue;
      }
      if (at > depth) {
        break;
      }
      if (!place) {
        ++count;
        continue;
      }
      const uint64_t chunk = AnchorChunk(path.data(), level);
      hashes[level] = AnchorHash(level == 0 ? 0 : hashes[level - 1], chunk);
      uint32_t slot = AnchorSlot(hashes[level], _anchors.size());
      while (_anchors[slot].link != kNoNode) {
        slot = slot + 1 == _anchors.size() ? 0 : slot + 1;
      }
      SDB_ASSERT(at - start < (size_t{1} << kIntoBits));
      _anchors[slot] = {
        .chunk = chunk,
        .parent = level == _anchor_first ? kRootAnchor : slots[level - 1],
        .link = node << kIntoBits | static_cast<uint32_t>(at - start),
        .seps = seps,
        .end = end,
      };
      slots[level] = slot;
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
      path.resize(depth);
      path.push_back(label);
      const auto span = SpanOf(run, child);
      SDB_ASSERT(children.Label() != kNoLabel || span.end == end);
      self(child, depth + 1, span.seps, span.end, place);
    }
  };
  visit(0, _chain.size(), 0, _separators, false);
  if (count == 0) {
    return;
  }
  _anchors.assign(
    count + count / 2 + 1,
    Anchor{.chunk = 0, .parent = 0, .link = kNoNode, .seps = 0, .end = 0});
  visit(0, _chain.size(), 0, _separators, true);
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
    self = seps + (Bit(_separator, route) ? 1 : 0);
    if (finger) {
      finger->steps.push_back({node, seps, end, depth});
    }
  }
}

template<bool kExact>
uint32_t PrefixTrie::Descend(bytes_view key, Finger* finger,
                             const Step* kept) const noexcept {
  const size_t chain = _chain.size();
  if (const size_t common = Mismatch(key, bytes_view{_chain});
      common != chain) {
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

PrefixTrie::PrefixTrie(duckdb::ReadStream& in) {
  _nodes = in.Read<uint32_t>();
  _dense = in.Read<uint32_t>();
  _separators = in.Read<uint32_t>();
  ReadArray(in, _dense_words);
  ReadArray(in, _dense_first);
  ReadArray(in, _chain);
  ReadArray(in, _labels);
  _labels.append(kLabelPad, 0);
  _labels.shrink_to_fit();
  ReadArray(in, _inner);
  ReadArray(in, _first);
  ReadArray(in, _terminal);
  ReadArray(in, _open);
  std::vector<uint64_t> routed;
  ReadArray(in, routed);
  _routes.reserve(routed.size());
  for (const auto bits : routed) {
    _routes.push_back({.bits = bits, .rank = 0});
  }
  bstring ends;
  ReadArray(in, ends);
  _ends.reserve(ends.size() + 2);
  _ends.push_back(0);
  _ends.append(ends);
  _ends.push_back(0);
  ReadArray(in, _wide);
  ReadArray(in, _wide_ends);
  ReadArray(in, _separator);
  ReadArray(in, _edged);
  ReadArray(in, _edge_offsets);
  ReadArray(in, _edge_bytes);
  _inner_rank = Ranks(_inner);
  IndexRoutes();
  BuildAnchors();
}

void PrefixTrie::Write(duckdb::WriteStream& out) const {
  out.Write<uint32_t>(_nodes);
  out.Write<uint32_t>(_dense);
  out.Write<uint32_t>(_separators);
  WriteArray(out, _dense_words);
  WriteArray(out, _dense_first);
  WriteArray(out, _chain);
  WriteArray(out, bytes_view{_labels}.substr(0, _labels.size() - kLabelPad));
  WriteArray(out, _inner);
  WriteArray(out, _first);
  WriteArray(out, _terminal);
  WriteArray(out, _open);
  std::vector<uint64_t> routed;
  routed.reserve(_routes.size());
  for (const auto& word : _routes) {
    routed.push_back(word.bits);
  }
  WriteArray(out, routed);
  WriteArray(out, bytes_view{_ends}.substr(1, _ends.size() - 2));
  WriteArray(out, _wide);
  WriteArray(out, _wide_ends);
  WriteArray(out, _separator);
  WriteArray(out, _edged);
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
    const bytes_view term = _window[i % kWindow];
    if (term.size() == depth) {
      _nodes[node].terminal = true;
      continue;
    }
    const byte_type label = term[depth];
    if (child == kNoNode || _nodes[child].label != label) {
      close(i);
      child = AppendChild(node, label);
      child_from = i;
    }
    ++_nodes[child].count;
    if (term.size() == depth + 1) {
      _nodes[child].terminal = true;
    }
  }
  close(to);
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
  }
  size_t lcp = 0;
  if (_added != 0) {
    lcp = CommonPrefixLength(bytes_view{_window[(_added - 1) % kWindow]}, term);
    _origin = std::min(_origin, CommonPrefixLength(bytes_view{_first}, term));
  } else {
    _first.assign(term);
    _origin = term.size();
  }
  _window[_added % kWindow].assign(term);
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

TrieDraft PrefixTrieBuilder::Finish() {
  TrieDraft draft;
  if (_nodes.empty()) {
    return draft;
  }
  draft.chain.assign(bytes_view{_first}.substr(0, _origin));
  uint32_t root = 0;
  for (const auto label : draft.chain) {
    root = _nodes[root].first;
    SDB_ASSERT(root != kNoNode && _nodes[root].label == label &&
               _nodes[root].next == kNoNode);
  }
  const size_t chain = draft.chain.size();
  const auto inner = [&](const Node& node) {
    const size_t depth = node.depth - chain;
    return node.first != kNoNode &&
           (depth < kTrieFull ||
            (node.count > kTrieSpan && depth < kTrieDepth));
  };
  draft.nodes.push_back({});
  struct Pending {
    uint32_t from;
    uint32_t to;
  };
  std::vector<Pending> stack{{.from = root, .to = 0}};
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
      draft.nodes[to].flags = flags;
      continue;
    }
    draft.nodes[to].flags = flags;
    uint32_t previous = kNoNode;
    for (auto child = node.first; child != kNoNode;
         child = _nodes[child].next) {
      const auto id = static_cast<uint32_t>(draft.nodes.size());
      draft.nodes.push_back({.label = _nodes[child].label});
      if (previous == kNoNode) {
        draft.nodes[to].child = id;
      } else {
        draft.nodes[previous].next = id;
      }
      previous = id;
      stack.push_back({.from = child, .to = id});
    }
  }
  Reset();
  return draft;
}

void PrefixTrieBuilder::Reset() noexcept {
  _nodes.clear();
  _open.clear();
  _window.clear();
  _first.clear();
  _origin = 0;
  _added = 0;
}

}  // namespace irs::term_dict
