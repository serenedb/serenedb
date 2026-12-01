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

#include <bit>
#include <iterator>
#include <utility>

#include "iresearch/formats/index/term_dict_format.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/bytes_utils.hpp"

namespace irs::term_dict {
namespace {

constexpr size_t kWindow = kTrieMaxSpan + 1;

}  // namespace

PrefixTrie::PrefixTrie(const TrieShape& shape)
  : PrefixTrie{shape, DeferredBuild{}} {
  Fill fill;
  uint64_t budget = kUnlimitedSteps;
  Build(shape, fill, budget);
}

PrefixTrie::PrefixTrie(const TrieShape& shape, DeferredBuild)
  : _chain{shape.chain}, _nodes{static_cast<uint32_t>(shape.flags.size())} {
  SDB_ASSERT(_nodes != 0 && shape.labels.size() == _nodes &&
             shape.depths.size() == _nodes &&
             shape.first.size() == size_t{_nodes} + 1);
}

bool PrefixTrie::Build(const TrieShape& shape, Fill& fill, uint64_t& budget) {
  const uint32_t nodes = _nodes;
  const auto flags = shape.flags;
  const auto labels = shape.labels;
  const auto depths = shape.depths;
  const auto first = shape.first;
  for (;;) {
    switch (fill.phase) {
      case 0:
        while (fill.dense != nodes) {
          if (!fill.scanning) {
            fill.level_end = fill.dense;
            fill.children = 0;
            fill.scanning = true;
          }
          while (fill.level_end != nodes &&
                 depths[fill.level_end] == depths[fill.dense]) {
            if (budget == 0) {
              return false;
            }
            --budget;
            fill.children += first[fill.level_end + 1] - first[fill.level_end];
            ++fill.level_end;
          }
          fill.scanning = false;
          if (fill.children <
              uint64_t{kDenseFanout} * (fill.level_end - fill.dense)) {
            break;
          }
          fill.dense = fill.level_end;
        }
        _dense = fill.dense;
        _dense_words.assign(4 * size_t{_dense}, 0);
        _dense_first.resize(_dense);
        fill.node = 0;
        fill.phase = 1;
        continue;
      case 1: {
        size_t node = fill.node;
        const bool done = StepRange(node, _dense, budget, [&](size_t at) {
          _dense_first[at] = first[at];
          auto* words = _dense_words.data() + 4 * at;
          for (auto child = first[at]; child != first[at + 1]; ++child) {
            words[labels[child] / 64] |= uint64_t{1} << (labels[child] % 64);
          }
        });
        fill.node = static_cast<uint32_t>(node);
        if (!done) {
          return false;
        }
        const uint32_t sparse = nodes - _dense;
        _labels.assign(labels.data() + _dense, sparse);
        _inner.assign((size_t{sparse} + 63) / 64, 0);
        _inner_rank.resize(_inner.size());
        fill.node = 0;
        fill.phase = 2;
        continue;
      }
      case 2: {
        size_t at = fill.node;
        const bool done = StepRange(at, nodes - _dense, budget, [&](size_t i) {
          const size_t node = _dense + i;
          if (first[node + 1] != first[node]) {
            _inner[i / 64] |= uint64_t{1} << (i % 64);
            _first.push_back(first[node]);
          }
        });
        fill.node = static_cast<uint32_t>(at);
        if (!done) {
          return false;
        }
        _first.push_back(nodes);
        fill.node = 0;
        fill.children = 0;
        fill.phase = 3;
        continue;
      }
      case 3: {
        size_t word = fill.node;
        const bool done =
          StepRange(word, _inner.size(), budget, [&](size_t i) {
            _inner_rank[i] = static_cast<uint32_t>(fill.children);
            fill.children += static_cast<uint32_t>(std::popcount(_inner[i]));
          });
        fill.node = static_cast<uint32_t>(word);
        if (!done) {
          return false;
        }
        _terminal.assign((size_t{nodes} + _chain.size() + 63) / 64, 0);
        _open.assign(_terminal.size(), 0);
        fill.node = 0;
        fill.phase = 4;
        continue;
      }
      case 4: {
        size_t node = fill.node;
        const bool done = StepRange(node, nodes, budget, [&](size_t i) {
          if ((flags[i] & kTrieTerminal) != 0) {
            _terminal[i / 64] |= uint64_t{1} << (i % 64);
          }
          if ((flags[i] & kTrieOpen) != 0) {
            _open[i / 64] |= uint64_t{1} << (i % 64);
          }
        });
        fill.node = static_cast<uint32_t>(node);
        if (!done) {
          return false;
        }
        fill.phase = 5;
        continue;
      }
      default:
        return true;
    }
  }
}

PrefixTrie::PrefixTrie(duckdb::ReadStream& in) {
  _nodes = in.Read<uint32_t>();
  _dense = in.Read<uint32_t>();
  ReadArray(in, _dense_words);
  ReadArray(in, _dense_first);
  ReadArray(in, _chain);
  ReadArray(in, _labels);
  ReadArray(in, _inner);
  ReadArray(in, _inner_rank);
  ReadArray(in, _first);
  ReadArray(in, _terminal);
  ReadArray(in, _open);
}

void PrefixTrie::Spans(ByteSpans& out) const {
  out.Value<uint32_t>(_nodes);
  out.Value<uint32_t>(_dense);
  out.Array(_dense_words);
  out.Array(_dense_first);
  out.Array(_chain);
  out.Array(_labels);
  out.Array(_inner);
  out.Array(_inner_rank);
  out.Array(_first);
  out.Array(_terminal);
  out.Array(_open);
}

void PrefixTrie::Write(duckdb::WriteStream& out) const {
  ByteSpans spans;
  Spans(spans);
  spans.WriteAll(out);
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

PrefixTrie PrefixTrieBuilder::Finish() {
  uint64_t budget = kUnlimitedSteps;
  FinishStep(budget);
  return TakeTrie();
}

bool PrefixTrieBuilder::Inner(const Node& node) const noexcept {
  const size_t depth = node.depth - std::min(_origin, _first.size());
  return node.first != kNoNode &&
         (depth < kTrieFull || (node.count > kTrieSpan && depth < kTrieDepth));
}

TrieShape PrefixTrieBuilder::Shape() const noexcept {
  return {
    .chain = bytes_view{_first}.substr(0, _origin),
    .flags = _finish.flags,
    .labels = _finish.labels,
    .depths = _finish.depths,
    .first = _finish.first,
  };
}

bool PrefixTrieBuilder::FinishStep(uint64_t& budget) {
  auto& f = _finish;
  for (;;) {
    switch (f.phase) {
      case 0: {
        if (_nodes.empty()) {
          f.trie = {};
          f.phase = 4;
          continue;
        }
        uint32_t root = 0;
        for (const auto label : bytes_view{_first}.substr(0, _origin)) {
          root = _nodes[root].first;
          SDB_ASSERT(root != kNoNode && _nodes[root].label == label &&
                     _nodes[root].next == kNoNode);
        }
        f.queue.assign(1, root);
        f.queue.reserve(_nodes.size());
        f.at = 0;
        f.phase = 1;
        continue;
      }
      case 1: {
        for (; f.at != f.queue.size(); ++f.at) {
          if (budget == 0) {
            return false;
          }
          --budget;
          const auto& node = _nodes[f.queue[f.at]];
          if (Inner(node)) {
            for (auto child = node.first; child != kNoNode;
                 child = _nodes[child].next) {
              f.queue.push_back(child);
            }
          }
        }
        const size_t count = f.queue.size();
        f.flags.assign(count, 0);
        f.labels.assign(count, 0);
        f.depths.assign(count, 0);
        f.first.assign(count + 1, 0);
        f.next = 1;
        f.at = 0;
        f.phase = 2;
        continue;
      }
      case 2: {
        const size_t count = f.queue.size();
        if (!StepRange(f.at, count, budget, [&](size_t at) {
              const auto& node = _nodes[f.queue[at]];
              f.first[at] = f.next;
              uint32_t children = 0;
              if (Inner(node)) {
                for (auto child = node.first; child != kNoNode;
                     child = _nodes[child].next) {
                  f.labels[f.next + children] = _nodes[child].label;
                  f.depths[f.next + children] = f.depths[at] + 1;
                  ++children;
                }
              }
              byte_type flag = node.terminal ? kTrieTerminal : 0;
              if (children == 0 && node.count > (node.terminal ? 1U : 0U)) {
                flag |= kTrieOpen;
              }
              f.flags[at] = flag;
              f.next += children;
            })) {
          return false;
        }
        f.first[count] = f.next;
        SDB_ASSERT(f.next == count);
        f.trie = PrefixTrie{Shape(), DeferredBuild{}};
        f.fill = {};
        f.phase = 3;
        continue;
      }
      case 3:
        if (!f.trie.Build(Shape(), f.fill, budget)) {
          return false;
        }
        f.phase = 4;
        continue;
      default: {
        auto trie = std::move(f.trie);
        Reset();
        _finish.trie = std::move(trie);
        _finish.phase = 4;
        return true;
      }
    }
  }
}

void PrefixTrieBuilder::Reset() noexcept {
  _nodes.clear();
  _open.clear();
  _window.clear();
  _first.clear();
  _origin = 0;
  _added = 0;
  _finish = {};
}

}  // namespace irs::term_dict
