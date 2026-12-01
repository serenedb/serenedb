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

#include "iresearch/formats/index/term_dict_index.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>

#include <algorithm>
#include <bit>
#include <string_view>
#include <vector>

#include "iresearch/formats/index/term_dict_format.hpp"

namespace irs::term_dict {

DictIndex::DictIndex(const FieldHead& head, bytes_view prefix, uint32_t blocks)
  : _prefix_size{static_cast<uint32_t>(prefix.size())},
    _blocks{blocks},
    _gated{GatesTerms(head.member, head.width)} {
  _min_key.assign(prefix);
  _min_key.append(ViewCast<byte_type>(std::string_view{head.min}));
  _max_key.assign(prefix);
  _max_key.append(ViewCast<byte_type>(std::string_view{head.max}));
  if (_max_key <= _min_key) {
    Corrupted("record", head.id);
  }
}

DictIndex::DictIndex(const FieldHead& head, bytes_view prefix, uint32_t blocks,
                     const Separators& separators, duckdb::ReadStream& in)
  : DictIndex{head, prefix, blocks} {
  if (blocks == 1) {
    return;
  }
  _root = Root{Slice(separators, head.first_block, blocks - 1), in};
  if (!_gated) {
    return;
  }
  _trie = PrefixTrie{in};
  ReadArray(in, _link_nodes);
  ReadArray(in, _link_depths);
  ReadArray(in, _masks);
  in.ReadData(reinterpret_cast<duckdb::data_ptr_t>(_held.words.data()),
              sizeof(_held.words));
  in.ReadData(reinterpret_cast<duckdb::data_ptr_t>(_masked.words.data()),
              sizeof(_masked.words));
  in.ReadData(_bits.data(), _bits.size());
}

void DictIndex::Spans(ByteSpans& out) const {
  SDB_ASSERT(!Small());
  _root.Spans(out);
  if (!_gated) {
    return;
  }
  _trie.Spans(out);
  out.Array(_link_nodes);
  out.Array(_link_depths);
  out.Array(_masks);
  out.View(_held.words.data(), sizeof(_held.words));
  out.View(_masked.words.data(), sizeof(_masked.words));
  out.View(_bits.data(), _bits.size());
}

void DictIndex::Write(duckdb::WriteStream& out) const {
  ByteSpans spans;
  Spans(spans);
  spans.WriteAll(out);
}

DictIndex::DictIndex(const FieldHead& head, bytes_view prefix, uint32_t blocks,
                     Root root, DictSections sections,
                     std::vector<uint32_t> link_nodes,
                     std::vector<uint8_t> link_depths)
  : DictIndex{head, prefix, blocks} {
  if (blocks == 1) {
    return;
  }
  _root = std::move(root);
  if (!_gated) {
    return;
  }
  _trie = std::move(sections.trie);
  SDB_ASSERT(!_trie.Empty());
  SDB_ASSERT(link_nodes.size() == blocks && link_depths.size() == blocks);
  _link_nodes = std::move(link_nodes);
  _link_depths = std::move(link_depths);
  _held = sections.held;
  for (size_t bit = 0; bit != sections.selected.size(); ++bit) {
    const byte_type b = sections.selected[bit];
    _bits[b] = static_cast<uint8_t>(bit);
    _masked.Add(b);
  }
  SDB_ASSERT(sections.masks.size() ==
             (sections.selected.empty() ? 0 : size_t{blocks}));
  _masks = std::move(sections.masks);
}

BlockNeed DictIndex::NeedOf(const ByteSet& bytes) const noexcept {
  uint64_t missing = 0;
  uint64_t masked = 0;
  for (size_t i = 0; i != bytes.words.size(); ++i) {
    missing |= bytes.words[i] & ~_held.words[i];
    masked |= bytes.words[i] & _masked.words[i];
  }
  if (missing != 0) {
    return {.bits = 0, .impossible = true};
  }
  BlockNeed need;
  if (masked == 0) {
    return need;
  }
  for (size_t i = 0; i != bytes.words.size(); ++i) {
    for (uint64_t word = bytes.words[i] & _masked.words[i]; word != 0;
         word &= word - 1) {
      const auto b = i * 64 + static_cast<size_t>(std::countr_zero(word));
      need.bits |= uint64_t{1} << _bits[b];
    }
  }
  return need;
}

size_t DictIndex::MemoryBytes() const noexcept {
  return (Small() ? 0 : _root.MemoryBytes() + _trie.MemoryBytes()) +
         _link_nodes.capacity() * sizeof(uint32_t) + _link_depths.capacity() +
         _masks.capacity() * sizeof(uint64_t);
}

uint32_t DictIndex::BlockEnd(bytes_view upper) const {
  if (upper.empty() || upper > MaxTerm()) {
    return _blocks;
  }
  PaddedKey key;
  return BlockOf(key.Assign(KeyPrefix(), upper)) + 1;
}

bool DictIndexBuilder::FinishStep(uint64_t& budget) {
  SDB_ASSERT(_gated);
  auto& f = _finish;
  auto& sections = f.sections;
  for (;;) {
    switch (f.phase) {
      case 0:
        if (!_trie.FinishStep(budget)) {
          return false;
        }
        sections.trie = _trie.TakeTrie();
        SDB_ASSERT(!_seen.empty());
        f.block = 0;
        f.present = {};
        f.phase = 1;
        continue;
      case 1: {
        for (; f.block != _seen.size(); ++f.block) {
          if (budget == 0) {
            return false;
          }
          const auto& seen = _seen[f.block];
          AddAll(sections.held, seen);
          uint64_t bytes = 0;
          for (size_t i = 0; i != seen.words.size(); ++i) {
            for (uint64_t word = seen.words[i]; word != 0; word &= word - 1) {
              ++f.present[i * 64 + static_cast<size_t>(std::countr_zero(word))];
              ++bytes;
            }
          }
          budget -= std::min(budget, 1 + bytes / 16);
        }
        auto& selected = sections.selected;
        for (size_t b = 0; b != f.present.size(); ++b) {
          if (f.present[b] != 0 && f.present[b] != _seen.size()) {
            selected.push_back(static_cast<byte_type>(b));
          }
        }
        absl::c_stable_sort(selected, [&](byte_type lhs, byte_type rhs) {
          return f.present[lhs] < f.present[rhs];
        });
        selected.resize(std::min(selected.size(), kMaskBits));
        absl::c_sort(selected);
        if (!selected.empty()) {
          sections.masks.resize(_seen.size());
        }
        f.block = 0;
        f.phase = 2;
        continue;
      }
      case 2: {
        const auto& selected = sections.selected;
        if (!selected.empty() &&
            !StepRange(f.block, _seen.size(), budget, [&](size_t block) {
              uint64_t mask = 0;
              for (size_t bit = 0; bit != selected.size(); ++bit) {
                if (_seen[block].Contains(selected[bit])) {
                  mask |= uint64_t{1} << bit;
                }
              }
              sections.masks[block] = mask;
            })) {
          return false;
        }
        _seen.clear();
        f.phase = 3;
        continue;
      }
      default:
        return true;
    }
  }
}

DictSections DictIndexBuilder::TakeSections() noexcept {
  auto sections = std::move(_finish.sections);
  _finish = {};
  return sections;
}

DictSections DictIndexBuilder::Finish() {
  uint64_t budget = kUnlimitedSteps;
  FinishStep(budget);
  return TakeSections();
}

DictIndexJob::DictIndexJob(const FieldHead& head, bytes_view prefix,
                           uint32_t blocks, const Separators& separators,
                           DictSections sections)
  : _head{head},
    _prefix{prefix},
    _separators{Slice(separators, head.first_block, blocks - 1)},
    _sections{std::move(sections)},
    _root{_separators, head.width != 0},
    _blocks{blocks},
    _gated{GatesTerms(head.member, head.width)} {
  SDB_ASSERT(blocks > 1);
  _min_key.assign(prefix);
  _min_key.append(ViewCast<byte_type>(std::string_view{head.min}));
  _max_key.assign(prefix);
  _max_key.append(ViewCast<byte_type>(std::string_view{head.max}));
}

bytes_view DictIndexJob::BlockPrefix(uint32_t block) const noexcept {
  const bool last = block + 1 == _blocks;
  const bytes_view lower =
    block == 0 ? bytes_view{_min_key} : SeparatorAt(_separators, block - 1);
  const bytes_view upper =
    last ? bytes_view{_max_key} : SeparatorAt(_separators, block);
  return lower.substr(0, CommonPrefixLength(lower, upper));
}

bool DictIndexJob::Step(duckdb::WriteStream& out, uint64_t& budget) {
  for (;;) {
    switch (_phase) {
      case Phase::Root:
        if (!_root.Step(budget)) {
          return false;
        }
        if (_gated) {
          SDB_ASSERT(!_sections.trie.Empty());
          _link_nodes.reserve(_blocks);
          _link_depths.reserve(_blocks);
          _path.assign(1, _sections.trie.Root());
        }
        _phase = Phase::Links;
        continue;
      case Phase::Links: {
        const auto& trie = _sections.trie;
        const size_t chain = trie.Chain().size();
        if (_gated && !StepRange(_block, _blocks, budget, [&](size_t block) {
              const auto term = BlockPrefix(static_cast<uint32_t>(block))
                                  .substr(_prefix.size());
              const size_t keep =
                std::min(CommonPrefixLength(bytes_view{_previous}, term),
                         _path.size() - 1);
              _path.resize(keep + 1);
              for (size_t at = keep; at != term.size(); ++at) {
                const uint32_t node = _path.back();
                if (trie.Open(node) || trie.Leaf(node)) {
                  break;
                }
                const uint32_t child = trie.ChildOf(node, term[at]);
                SDB_ASSERT(child != kNoNode);
                _path.push_back(child);
              }
              SDB_ASSERT(_path.size() > chain);
              _previous.assign(term);
              _link_nodes.push_back(_path.back());
              _link_depths.push_back(
                static_cast<uint8_t>(_path.size() - 1 - chain));
            })) {
          return false;
        }
        _index.emplace(_head, _prefix, _blocks, _root.Take(),
                       std::move(_sections), std::move(_link_nodes),
                       std::move(_link_depths));
        _index->Spans(_spans);
        _phase = Phase::Write;
        continue;
      }
      case Phase::Write:
        return _spans.WriteTo(out, budget);
    }
  }
}

}  // namespace irs::term_dict
