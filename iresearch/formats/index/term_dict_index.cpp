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
#include <array>
#include <bit>
#include <vector>

#include "iresearch/formats/index/term_dict_format.hpp"

namespace irs::term_dict {
namespace {

duckdb::string_t JoinKey(ArenaAllocator& arena, bytes_view prefix,
                         bytes_view term) {
  const auto size = prefix.size() + term.size();
  std::array<char, duckdb::string_t::INLINE_LENGTH> inlined;
  auto* data =
    size <= inlined.size() ? inlined.data() : arena.Allocate<char>(size);
  absl::c_copy(prefix, data);
  absl::c_copy(term, data + prefix.size());
  return duckdb::string_t{data, static_cast<uint32_t>(size)};
}

}  // namespace

DictIndex::DictIndex(const FieldHead& head, bytes_view prefix, uint32_t blocks,
                     ArenaAllocator& keys)
  : _min_key{JoinKey(keys, prefix, head.min.AsBytesView())},
    _max_key{JoinKey(keys, prefix, head.max.AsBytesView())},
    _prefix_size{static_cast<uint32_t>(prefix.size())},
    _blocks{blocks},
    _gated{GatesTerms(head.member, head.width)} {
  if (MaxKey() <= MinKey()) {
    Corrupted("record", head.id);
  }
}

DictIndex::DictIndex(const FieldHead& head, bytes_view prefix, uint32_t blocks,
                     SeparatorsView separators, duckdb::ReadStream& in,
                     ArenaAllocator& keys)
  : DictIndex{head, prefix, blocks, keys} {
  if (blocks == 1) {
    return;
  }
  _root = Root{Slice(separators, head.first_block, blocks - 1), in, keys};
  if (!_gated) {
    return;
  }
  _trie = PrefixTrie{in, keys};
  _link_nodes = ReadSpan<uint32_t>(in, keys);
  _link_depths = ReadSpan<uint8_t>(in, keys);
  _masks = ReadSpan<uint64_t>(in, keys);
  in.ReadData(reinterpret_cast<duckdb::data_ptr_t>(_held.words.data()),
              sizeof(_held.words));
  in.ReadData(reinterpret_cast<duckdb::data_ptr_t>(_masked.words.data()),
              sizeof(_masked.words));
  in.ReadData(_bits.data(), _bits.size());
}

void DictIndex::Write(duckdb::WriteStream& out) const {
  SDB_ASSERT(!Small());
  _root.Write(out);
  if (!_gated) {
    return;
  }
  _trie.Write(out);
  WriteArray(out, _link_nodes);
  WriteArray(out, _link_depths);
  WriteArray(out, _masks);
  out.WriteData(reinterpret_cast<duckdb::const_data_ptr_t>(_held.words.data()),
                sizeof(_held.words));
  out.WriteData(
    reinterpret_cast<duckdb::const_data_ptr_t>(_masked.words.data()),
    sizeof(_masked.words));
  out.WriteData(_bits.data(), _bits.size());
}

DictIndex::DictIndex(const FieldHead& head, bytes_view prefix, uint32_t blocks,
                     SeparatorsView separators, const DictSections& sections,
                     ArenaAllocator& keys, TrackedAllocator<> alloc)
  : DictIndex{head, prefix, blocks, keys} {
  if (blocks == 1) {
    return;
  }
  SDB_ASSERT(size_t{head.first_block} + blocks <= separators.offsets.size());
  _root = Root{Slice(separators, head.first_block, blocks - 1), head.width != 0,
               keys};
  if (!_gated) {
    return;
  }
  _trie = sections.trie;
  SDB_ASSERT(!_trie.Empty());
  const std::span<uint32_t> link_nodes{keys.Allocate<uint32_t>(blocks), blocks};
  const std::span<uint8_t> link_depths{keys.Allocate<uint8_t>(blocks), blocks};
  const size_t chain = _trie.Chain().size();
  TrackedVector<uint32_t> path{alloc};
  path.push_back(_trie.Root());
  bytes_view previous;
  for (uint32_t block = 0; block != blocks; ++block) {
    const auto term = BlockPrefix(block).substr(prefix.size());
    const size_t keep =
      std::min(CommonPrefixLength(previous, term), path.size() - 1);
    path.resize(keep + 1);
    for (size_t at = keep; at != term.size(); ++at) {
      const uint32_t node = path.back();
      if (_trie.Open(node) || _trie.Leaf(node)) {
        break;
      }
      const uint32_t child = _trie.ChildOf(node, term[at]);
      SDB_ASSERT(child != kNoNode);
      path.push_back(child);
    }
    SDB_ASSERT(path.size() > chain);
    previous = term;
    link_nodes[block] = path.back();
    link_depths[block] = static_cast<uint8_t>(path.size() - 1 - chain);
  }
  _link_nodes = link_nodes;
  _link_depths = link_depths;
  _held = sections.held;
  for (size_t bit = 0; bit != sections.selected.size(); ++bit) {
    const byte_type b = sections.selected[bit];
    _bits[b] = static_cast<uint8_t>(bit);
    _masked.Add(b);
  }
  SDB_ASSERT(sections.masks.size() ==
             (sections.selected.empty() ? 0 : size_t{blocks}));
  _masks = sections.masks;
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
  const auto key_bytes = [](const duckdb::string_t& key) -> size_t {
    return key.IsInlined() ? 0 : key.GetSize();
  };
  return key_bytes(_min_key) + key_bytes(_max_key) +
         (Small() ? 0 : _root.MemoryBytes() + _trie.MemoryBytes()) +
         _link_nodes.size_bytes() + _link_depths.size_bytes() +
         _masks.size_bytes();
}

uint32_t DictIndex::BlockEnd(bytes_view upper) const {
  if (upper.empty() || upper > MaxTerm()) {
    return _blocks;
  }
  PaddedKey key;
  return BlockOf(key.Assign(KeyPrefix(), upper)) + 1;
}

void DictIndexBuilder::FinishMasks(DictSections& sections,
                                   ArenaAllocator& arena) const {
  SDB_ASSERT(!_seen.empty());
  std::array<uint64_t, 256> present{};
  for (const auto& seen : _seen) {
    AddAll(sections.held, seen);
    for (size_t i = 0; i != seen.words.size(); ++i) {
      for (uint64_t word = seen.words[i]; word != 0; word &= word - 1) {
        ++present[i * 64 + static_cast<size_t>(std::countr_zero(word))];
      }
    }
  }
  std::array<byte_type, 256> candidates{};
  size_t count = 0;
  for (size_t b = 0; b != present.size(); ++b) {
    if (present[b] != 0 && present[b] != _seen.size()) {
      candidates[count++] = static_cast<byte_type>(b);
    }
  }
  const std::span<byte_type> varying{candidates.data(), count};
  absl::c_stable_sort(varying, [&](byte_type lhs, byte_type rhs) {
    return present[lhs] < present[rhs];
  });
  const auto kept = varying.first(std::min(count, kMaskBits));
  absl::c_sort(kept);
  if (kept.empty()) {
    return;
  }
  auto* selected = arena.Allocate<byte_type>(kept.size());
  absl::c_copy(kept, selected);
  auto* masks = arena.Allocate<uint64_t>(_seen.size());
  for (size_t block = 0; block != _seen.size(); ++block) {
    uint64_t mask = 0;
    for (size_t bit = 0; bit != kept.size(); ++bit) {
      if (_seen[block].Contains(kept[bit])) {
        mask |= uint64_t{1} << bit;
      }
    }
    masks[block] = mask;
  }
  sections.selected = {selected, kept.size()};
  sections.masks = {masks, _seen.size()};
}

DictSections DictIndexBuilder::Finish(ArenaAllocator& arena) {
  SDB_ASSERT(_gated);
  DictSections sections{.trie = _trie.Finish(arena)};
  FinishMasks(sections, arena);
  _seen.clear();
  return sections;
}

}  // namespace irs::term_dict
