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

#include "iresearch/formats/index/term_dict_format.hpp"
#include "iresearch/utils/bit_utils.hpp"

namespace irs::term_dict {

DictTrie BuildTrie(const FieldHead& head, bytes_view prefix, uint32_t blocks,
                   SeparatorsView separators, DictSections&& sections,
                   ArenaAllocator& arena) {
  SDB_ASSERT(blocks > 1);
  DictTrie trie;
  SDB_ASSERT(size_t{head.first_block} + blocks <= separators.offsets.size());
  const auto slice = Slice(separators, head.first_block, blocks - 1);
  const bool gated = GatesTerms(head.member, head.width);
  TrieDraft single{arena};
  if (!gated) {
    const auto min = head.min.AsBytesView();
    single.chain =
      min.substr(0, CommonPrefixLength(min, head.max.AsBytesView()));
    single.nodes.push_back({.flags = kTrieTerm | kTrieOpen});
  }
  auto& draft = gated ? sections.draft : single;
  const auto chain = arena.Span<byte_type>(draft.chain.size());
  absl::c_copy(draft.chain, chain.begin());
  draft.chain = {chain.data(), chain.size()};
  trie.trie = PrefixTrie{
    std::move(draft), blocks - 1,
    [&](uint32_t i) { return SeparatorAt(slice, i).substr(prefix.size()); },
    arena};
  SDB_ASSERT(!trie.trie.Empty());
  if (!gated) {
    return trie;
  }
  trie.held = sections.held;
  for (size_t bit = 0; bit != sections.selected.size(); ++bit) {
    const byte_type b = sections.selected[bit];
    trie.bits[b] = static_cast<uint8_t>(bit);
    trie.masked.Add(b);
  }
  SDB_ASSERT(sections.masks.size() ==
             (sections.selected.empty() ? 0 : size_t{blocks}));
  const auto masks = arena.Span<uint64_t>(sections.masks.size());
  absl::c_copy(sections.masks, masks.begin());
  trie.masks = masks;
  return trie;
}

DictTrie ReadTrie(duckdb::InputFileReader& in, uint64_t size, uint32_t blocks,
                  bool gated, field_id field, ArenaAllocator& arena) {
  SDB_ASSERT(blocks > 1);
  if (size > in.Available()) {
    Corrupted("dictionary index", field);
  }
  const auto end = in.Position() + size;
  DictTrie trie;
  trie.trie = PrefixTrie{in, arena};
  if (trie.trie.Separators() != blocks - 1) {
    Corrupted("trie", field);
  }
  if (gated) {
    trie.masks = ReadSpan<uint64_t>(in, arena);
    in.ReadData(reinterpret_cast<duckdb::data_ptr_t>(trie.held.words.data()),
                sizeof(trie.held.words));
    in.ReadData(reinterpret_cast<duckdb::data_ptr_t>(trie.masked.words.data()),
                sizeof(trie.masked.words));
    in.ReadData(trie.bits.data(), trie.bits.size());
    const bool masked = absl::c_any_of(trie.masked.words,
                                       [](uint64_t word) { return word != 0; });
    if (trie.masks.size() != (masked ? size_t{blocks} : 0) ||
        absl::c_any_of(trie.bits, [](uint8_t bit) { return bit >= 64; })) {
      Corrupted("block masks", field);
    }
  }
  if (in.Position() != end) {
    Corrupted("dictionary index", field);
  }
  return trie;
}

void WriteTrie(duckdb::WriteStream& out, const DictTrie& trie, bool gated) {
  SDB_ASSERT(!trie.trie.Empty());
  trie.trie.Write(out);
  if (!gated) {
    return;
  }
  WriteArray(out, trie.masks);
  out.WriteData(
    reinterpret_cast<duckdb::const_data_ptr_t>(trie.held.words.data()),
    sizeof(trie.held.words));
  out.WriteData(
    reinterpret_cast<duckdb::const_data_ptr_t>(trie.masked.words.data()),
    sizeof(trie.masked.words));
  out.WriteData(trie.bits.data(), trie.bits.size());
}

DictIndex::DictIndex(bytes_view prefix, duckdb::string_t min,
                     duckdb::string_t max, uint32_t blocks, bool gated,
                     DictTrie&& trie)
  : _min{min},
    _max{max},
    _trie{std::move(trie)},
    _prefix_size{static_cast<uint32_t>(prefix.size())},
    _blocks{blocks},
    _gated{gated} {
  SDB_ASSERT(prefix.size() <= _prefix.size() && MinTerm() < MaxTerm());
  SDB_ASSERT(OneBlock() == _trie.trie.Empty());
  absl::c_copy(prefix, _prefix.begin());
}

BlockNeed DictIndex::NeedOf(const ByteSet& bytes) const noexcept {
  uint64_t missing = 0;
  uint64_t masked = 0;
  for (size_t i = 0; i != bytes.words.size(); ++i) {
    missing |= bytes.words[i] & ~_trie.held.words[i];
    masked |= bytes.words[i] & _trie.masked.words[i];
  }
  if (missing != 0) {
    return {.bits = 0, .impossible = true};
  }
  BlockNeed need;
  if (masked == 0) {
    return need;
  }
  for (size_t i = 0; i != bytes.words.size(); ++i) {
    ForEachSetBit(bytes.words[i] & _trie.masked.words[i], [&](uint32_t bit) {
      need.bits |= uint64_t{1} << _trie.bits[i * 64 + bit];
    });
  }
  return need;
}

size_t DictIndex::MemoryBytes() const noexcept {
  const auto key_bytes = [](const duckdb::string_t& key) -> size_t {
    return key.IsInlined() ? 0 : key.GetSize();
  };
  return key_bytes(_min) + key_bytes(_max) +
         (OneBlock() ? 0 : _trie.trie.MemoryBytes()) + _trie.masks.size_bytes();
}

uint32_t DictIndex::BlockEnd(bytes_view upper, TrackedAllocator<> alloc) const {
  if (upper.empty() || upper > MaxTerm()) {
    return _blocks;
  }
  PaddedKey key{alloc};
  return BlockOf(key.Assign(KeyPrefix(), upper)) + 1;
}

void DictIndexBuilder::FinishMasks(DictSections& sections,
                                   ArenaAllocator& arena) const {
  SDB_ASSERT(!_seen.empty());
  std::array<uint64_t, 256> present{};
  for (const auto& seen : _seen) {
    AddAll(sections.held, seen);
    for (size_t i = 0; i != seen.words.size(); ++i) {
      ForEachSetBit(seen.words[i],
                    [&](uint32_t bit) { ++present[i * 64 + bit]; });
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
  const auto selected = arena.Span<byte_type>(kept.size());
  absl::c_copy(kept, selected.begin());
  const auto masks = arena.Span<uint64_t>(_seen.size());
  for (size_t block = 0; block != _seen.size(); ++block) {
    uint64_t mask = 0;
    for (size_t bit = 0; bit != kept.size(); ++bit) {
      if (_seen[block].Contains(kept[bit])) {
        mask |= uint64_t{1} << bit;
      }
    }
    masks[block] = mask;
  }
  sections.selected = selected;
  sections.masks = masks;
}

DictSections DictIndexBuilder::Finish(ArenaAllocator& arena) {
  SDB_ASSERT(_gated);
  DictSections sections{.draft = _trie.Finish(arena)};
  FinishMasks(sections, arena);
  _seen.clear();
  return sections;
}

}  // namespace irs::term_dict
