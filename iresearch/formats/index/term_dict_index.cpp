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
#include <memory>
#include <string_view>
#include <vector>

#include "iresearch/formats/index/term_dict_format.hpp"
#include "iresearch/utils/bit_utils.hpp"

namespace irs::term_dict {

std::unique_ptr<DictTrie> BuildTrie(const FieldHead& head, bytes_view prefix,
                                    uint32_t blocks,
                                    const Separators& separators,
                                    DictSections&& sections) {
  SDB_ASSERT(blocks > 1);
  auto trie = std::make_unique<DictTrie>();
  SDB_ASSERT(size_t{head.first_block} + blocks <= separators.offsets.size());
  const auto slice = Slice(separators, head.first_block, blocks - 1);
  const bool gated = GatesTerms(head.member, head.width);
  if (!gated) {
    const bytes_view min = head.min;
    sections.draft.chain.assign(
      min.substr(0, CommonPrefixLength(min, bytes_view{head.max})));
    sections.draft.nodes.push_back({.flags = kTrieTerm | kTrieOpen});
  }
  trie->trie = PrefixTrie{
    std::move(sections.draft), blocks - 1,
    [&](uint32_t i) { return SeparatorAt(slice, i).substr(prefix.size()); }};
  SDB_ASSERT(!trie->trie.Empty());
  if (!gated) {
    return trie;
  }
  trie->held = sections.held;
  for (size_t bit = 0; bit != sections.selected.size(); ++bit) {
    const byte_type b = sections.selected[bit];
    trie->bits[b] = static_cast<uint8_t>(bit);
    trie->masked.Add(b);
  }
  SDB_ASSERT(sections.masks.size() ==
             (sections.selected.empty() ? 0 : size_t{blocks}));
  trie->masks = std::move(sections.masks);
  return trie;
}

std::unique_ptr<DictTrie> ReadTrie(duckdb::InputFileReader& in, uint64_t size,
                                   uint32_t blocks, bool gated,
                                   field_id field) {
  SDB_ASSERT(blocks > 1);
  if (size > in.Available()) {
    Corrupted("dictionary index", field);
  }
  const auto end = in.Position() + size;
  auto trie = std::make_unique<DictTrie>();
  trie->trie = PrefixTrie{in};
  if (trie->trie.Separators() != blocks - 1) {
    Corrupted("trie", field);
  }
  if (gated) {
    ReadArray(in, trie->masks);
    in.ReadData(reinterpret_cast<duckdb::data_ptr_t>(trie->held.words.data()),
                sizeof(trie->held.words));
    in.ReadData(reinterpret_cast<duckdb::data_ptr_t>(trie->masked.words.data()),
                sizeof(trie->masked.words));
    in.ReadData(trie->bits.data(), trie->bits.size());
    const bool masked = absl::c_any_of(trie->masked.words,
                                       [](uint64_t word) { return word != 0; });
    if (trie->masks.size() != (masked ? size_t{blocks} : 0) ||
        absl::c_any_of(trie->bits, [](uint8_t bit) { return bit >= 64; })) {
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

DictIndex::DictIndex(bytes_view prefix, bstring&& min, bstring&& max,
                     uint32_t blocks, bool gated,
                     std::unique_ptr<DictTrie> trie)
  : _min{std::move(min)},
    _max{std::move(max)},
    _trie{std::move(trie)},
    _prefix_size{static_cast<uint32_t>(prefix.size())},
    _blocks{blocks},
    _gated{gated} {
  SDB_ASSERT(prefix.size() <= _prefix.size() && _min < _max);
  SDB_ASSERT(OneBlock() == !_trie);
  absl::c_copy(prefix, _prefix.begin());
}

BlockNeed DictIndex::NeedOf(const ByteSet& bytes) const noexcept {
  if (OneBlock()) {
    return {};
  }
  uint64_t missing = 0;
  uint64_t masked = 0;
  for (size_t i = 0; i != bytes.words.size(); ++i) {
    missing |= bytes.words[i] & ~_trie->held.words[i];
    masked |= bytes.words[i] & _trie->masked.words[i];
  }
  if (missing != 0) {
    return {.bits = 0, .impossible = true};
  }
  BlockNeed need;
  if (masked == 0) {
    return need;
  }
  for (size_t i = 0; i != bytes.words.size(); ++i) {
    ForEachSetBit(bytes.words[i] & _trie->masked.words[i], [&](uint32_t bit) {
      need.bits |= uint64_t{1} << _trie->bits[i * 64 + bit];
    });
  }
  return need;
}

size_t DictIndex::MemoryBytes() const noexcept {
  if (OneBlock()) {
    return 0;
  }
  return sizeof(DictTrie) + _trie->trie.MemoryBytes() +
         _trie->masks.capacity() * sizeof(uint64_t);
}

uint32_t DictIndex::BlockEnd(bytes_view upper) const {
  if (upper.empty() || upper > MaxTerm()) {
    return _blocks;
  }
  PaddedKey key;
  return BlockOf(key.Assign(KeyPrefix(), upper)) + 1;
}

void DictIndexBuilder::FinishMasks(DictSections& sections) const {
  SDB_ASSERT(!_seen.empty());
  std::array<uint64_t, 256> present{};
  for (const auto& seen : _seen) {
    AddAll(sections.held, seen);
    for (size_t i = 0; i != seen.words.size(); ++i) {
      ForEachSetBit(seen.words[i],
                    [&](uint32_t bit) { ++present[i * 64 + bit]; });
    }
  }
  auto& selected = sections.selected;
  for (size_t b = 0; b != present.size(); ++b) {
    if (present[b] != 0 && present[b] != _seen.size()) {
      selected.push_back(static_cast<byte_type>(b));
    }
  }
  absl::c_stable_sort(selected, [&](byte_type lhs, byte_type rhs) {
    return present[lhs] < present[rhs];
  });
  selected.resize(std::min(selected.size(), kMaskBits));
  absl::c_sort(selected);
  if (selected.empty()) {
    return;
  }
  sections.masks.resize(_seen.size());
  for (size_t block = 0; block != _seen.size(); ++block) {
    uint64_t mask = 0;
    for (size_t bit = 0; bit != selected.size(); ++bit) {
      if (_seen[block].Contains(selected[bit])) {
        mask |= uint64_t{1} << bit;
      }
    }
    sections.masks[block] = mask;
  }
}

DictSections DictIndexBuilder::Finish() {
  SDB_ASSERT(_gated);
  DictSections sections{.draft = _trie.Finish()};
  FinishMasks(sections);
  _seen.clear();
  return sections;
}

}  // namespace irs::term_dict
