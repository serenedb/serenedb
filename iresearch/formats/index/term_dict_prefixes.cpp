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

#include <bit>
#include <iterator>
#include <utility>

#include "iresearch/formats/index/term_dict_format.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/bytes_utils.hpp"

namespace irs::term_dict {
namespace {

constexpr size_t kWindow = kTrieMaxSpan + 1;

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

}  // namespace

PrefixTrie::PrefixTrie(const TrieShape& shape, ArenaAllocator& arena) {
  const auto nodes = static_cast<uint32_t>(shape.flags.size());
  SDB_ASSERT(nodes != 0 && shape.labels.size() == nodes &&
             shape.depths.size() == nodes &&
             shape.first.size() == size_t{nodes} + 1);
  const auto flags = shape.flags;
  const auto labels = shape.labels;
  const auto depths = shape.depths;
  const auto first = shape.first;
  _chain = Copied<byte_type>(arena, shape.chain);

  uint32_t dense = 0;
  while (dense != nodes) {
    uint32_t level_end = dense;
    uint64_t children = 0;
    while (level_end != nodes && depths[level_end] == depths[dense]) {
      children += first[level_end + 1] - first[level_end];
      ++level_end;
    }
    if (children < uint64_t{kDenseFanout} * (level_end - dense)) {
      break;
    }
    dense = level_end;
  }

  _nodes = nodes;
  _dense = dense;
  const auto dense_words = Zeroed<uint64_t>(arena, 4 * size_t{dense});
  const auto dense_first = Placed<uint32_t>(arena, dense);
  for (uint32_t node = 0; node != dense; ++node) {
    dense_first[node] = first[node];
    auto* words = dense_words.data() + 4 * size_t{node};
    for (auto child = first[node]; child != first[node + 1]; ++child) {
      words[labels[child] / 64] |= uint64_t{1} << (labels[child] % 64);
    }
  }
  _dense_words = dense_words;
  _dense_first = dense_first;
  const uint32_t sparse = nodes - dense;
  _labels = Copied<byte_type>(arena, labels.subspan(dense));
  const auto inner = Zeroed<uint64_t>(arena, (size_t{sparse} + 63) / 64);
  const auto inner_rank = Placed<uint32_t>(arena, inner.size());
  for (uint32_t at = 0; at != sparse; ++at) {
    const uint32_t node = dense + at;
    if (first[node + 1] != first[node]) {
      inner[at / 64] |= uint64_t{1} << (at % 64);
    }
  }
  uint32_t rank = 0;
  for (size_t word = 0; word != inner.size(); ++word) {
    inner_rank[word] = rank;
    rank += static_cast<uint32_t>(std::popcount(inner[word]));
  }
  _inner = inner;
  _inner_rank = inner_rank;
  const auto firsts = Placed<uint32_t>(arena, size_t{rank} + 1);
  size_t next = 0;
  for (uint32_t at = 0; at != sparse; ++at) {
    const uint32_t node = dense + at;
    if (first[node + 1] != first[node]) {
      firsts[next++] = first[node];
    }
  }
  firsts[next] = nodes;
  _first = firsts;
  const auto terminal =
    Zeroed<uint64_t>(arena, (size_t{nodes} + _chain.size() + 63) / 64);
  const auto open = Zeroed<uint64_t>(arena, terminal.size());
  for (uint32_t node = 0; node != nodes; ++node) {
    if ((flags[node] & kTrieTerminal) != 0) {
      terminal[node / 64] |= uint64_t{1} << (node % 64);
    }
    if ((flags[node] & kTrieOpen) != 0) {
      open[node / 64] |= uint64_t{1} << (node % 64);
    }
  }
  _terminal = terminal;
  _open = open;
}

PrefixTrie::PrefixTrie(duckdb::ReadStream& in, ArenaAllocator& arena) {
  _nodes = in.Read<uint32_t>();
  _dense = in.Read<uint32_t>();
  _dense_words = ReadSpan<uint64_t>(in, arena);
  _dense_first = ReadSpan<uint32_t>(in, arena);
  _chain = ReadSpan<byte_type>(in, arena);
  _labels = ReadSpan<byte_type>(in, arena);
  _inner = ReadSpan<uint64_t>(in, arena);
  _inner_rank = ReadSpan<uint32_t>(in, arena);
  _first = ReadSpan<uint32_t>(in, arena);
  _terminal = ReadSpan<uint64_t>(in, arena);
  _open = ReadSpan<uint64_t>(in, arena);
}

void PrefixTrie::Write(duckdb::WriteStream& out) const {
  out.Write<uint32_t>(_nodes);
  out.Write<uint32_t>(_dense);
  WriteArray(out, _dense_words);
  WriteArray(out, _dense_first);
  WriteArray(out, _chain);
  WriteArray(out, _labels);
  WriteArray(out, _inner);
  WriteArray(out, _inner_rank);
  WriteArray(out, _first);
  WriteArray(out, _terminal);
  WriteArray(out, _open);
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

PrefixTrie PrefixTrieBuilder::Finish(ArenaAllocator& arena) {
  if (_nodes.empty()) {
    return {};
  }
  const bytes_view chain{_first.data(), _origin};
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
  const TrackedAllocator<> alloc = _nodes.get_allocator();
  TrackedVector<uint32_t> queue{alloc};
  queue.reserve(_nodes.size());
  queue.push_back(root);
  for (size_t at = 0; at != queue.size(); ++at) {
    const auto& node = _nodes[queue[at]];
    if (inner(node)) {
      for (auto child = node.first; child != kNoNode;
           child = _nodes[child].next) {
        queue.push_back(child);
      }
    }
  }
  const size_t count = queue.size();
  TrackedVector<byte_type> flags(count, alloc);
  TrackedVector<byte_type> labels(count, alloc);
  TrackedVector<uint32_t> depths(count, alloc);
  TrackedVector<uint32_t> first(count + 1, alloc);
  uint32_t next = 1;
  for (size_t at = 0; at != count; ++at) {
    const auto& node = _nodes[queue[at]];
    first[at] = next;
    uint32_t children = 0;
    if (inner(node)) {
      for (auto child = node.first; child != kNoNode;
           child = _nodes[child].next) {
        labels[next + children] = _nodes[child].label;
        depths[next + children] = depths[at] + 1;
        ++children;
      }
    }
    byte_type flag = node.terminal ? kTrieTerminal : 0;
    if (children == 0 && node.count > (node.terminal ? 1U : 0U)) {
      flag |= kTrieOpen;
    }
    flags[at] = flag;
    next += children;
  }
  first[count] = next;
  SDB_ASSERT(next == count);
  PrefixTrie trie{
    TrieShape{
      .chain = chain,
      .flags = flags,
      .labels = labels,
      .depths = depths,
      .first = first,
    },
    arena,
  };
  Reset();
  return trie;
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
