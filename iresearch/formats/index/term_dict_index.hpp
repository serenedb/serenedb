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

#include <algorithm>
#include <array>
#include <cstdint>
#include <iresearch/common/serializer/write_stream.hpp>
#include <iresearch/storage/external_file_cache/input_file_reader.hpp>
#include <memory>
#include <vector>

#include "iresearch/formats/index/term_dict_format.hpp"
#include "iresearch/formats/index/term_dict_key.hpp"
#include "iresearch/formats/index/term_dict_meta.hpp"
#include "iresearch/formats/index/term_dict_prefixes.hpp"
#include "iresearch/formats/index/term_dict_separators.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/byte_set.hpp"
#include "iresearch/utils/string.hpp"

namespace irs::term_dict {

inline constexpr size_t kMaskBits = 64;
inline constexpr size_t kMaskUnionBytes = sizeof(ByteSet::words);

struct BlockNeed {
  uint64_t bits = 0;
  bool impossible = false;
};

constexpr bool GatesTerms(DictMember member, uint32_t width) noexcept {
  return width == 0 && member == DictMember::Strings;
}

struct DictSections {
  TrieDraft draft;
  ByteSet held;
  std::vector<byte_type> selected;
  std::vector<uint64_t> masks;
};

std::unique_ptr<DictTrie> BuildTrie(const FieldHead& head, bytes_view prefix,
                                    uint32_t blocks,
                                    const Separators& separators,
                                    DictSections&& sections);
std::unique_ptr<DictTrie> ReadTrie(duckdb::InputFileReader& in, uint64_t size,
                                   uint32_t blocks, bool gated, field_id field);
void WriteTrie(duckdb::WriteStream& out, const DictTrie& trie, bool gated);

class DictIndex {
 public:
  DictIndex(bytes_view prefix, bstring&& min, bstring&& max, uint32_t blocks,
            bool gated, std::unique_ptr<DictTrie> trie);

  uint32_t Blocks() const noexcept { return _blocks; }
  bool OneBlock() const noexcept { return _blocks == 1; }
  size_t MemoryBytes() const noexcept;

  bytes_view KeyPrefix() const noexcept {
    return {_prefix.data(), _prefix_size};
  }
  bytes_view MinTerm() const noexcept { return _min; }
  bytes_view MaxTerm() const noexcept { return _max; }

  uint32_t BlockOf(Probe key) const noexcept {
    return OneBlock() ? 0
                      : _trie->trie.BlockOf(KeyOf(key).substr(_prefix_size));
  }
  uint32_t BlockHolding(Probe key) const noexcept {
    return OneBlock()
             ? 0
             : _trie->trie.BlockHolding(KeyOf(key).substr(_prefix_size));
  }
  uint32_t BlockHolding(Probe key, PrefixTrie::Finger& finger) const noexcept {
    return OneBlock() ? 0
                      : _trie->trie.BlockHolding(
                          KeyOf(key).substr(_prefix_size), finger);
  }
  uint32_t FindFrom(uint32_t block, Probe key) const noexcept {
    return std::max(block, BlockOf(key));
  }
  uint32_t BlockEnd(bytes_view upper) const;

  const PrefixTrie& Trie() const noexcept {
    SDB_ASSERT(!OneBlock());
    return _trie->trie;
  }
  bool Gated() const noexcept { return _gated; }

  BlockNeed NeedOf(const ByteSet& bytes) const noexcept;
  bool Holds(uint32_t block, BlockNeed need) const noexcept {
    if (need.bits == 0) {
      return !need.impossible;
    }
    return (_trie->masks[block] & need.bits) == need.bits;
  }
  bool MayHoldAny(const ByteSet& bytes) const noexcept {
    SDB_ASSERT(!OneBlock());
    const auto& held = _trie->held.words;
    return ((bytes.words[0] & held[0]) | (bytes.words[1] & held[1]) |
            (bytes.words[2] & held[2]) | (bytes.words[3] & held[3])) != 0;
  }

 private:
  bstring _min;
  bstring _max;
  std::unique_ptr<DictTrie> _trie;
  std::array<byte_type, kMaxOrdinalBytes> _prefix{};
  uint32_t _prefix_size;
  uint32_t _blocks;
  bool _gated;
};

class DictIndexBuilder {
 public:
  void Reset(bool gated) noexcept {
    _trie.Reset();
    _seen.clear();
    _terms = 0;
    _gated = gated;
  }

  template<typename TermAt>
  void Add(uint32_t count, TermAt&& term_at) {
    SDB_ASSERT(count != 0);
    if (!_gated) {
      return;
    }
    auto& seen = _seen.emplace_back();
    _terms += count;
    _trie.SetSpan(static_cast<uint32_t>(std::clamp<uint64_t>(
      _terms / _seen.size() / 2, kTrieSpan, kTrieMaxSpan)));
    for (uint32_t i = 0; i != count; ++i) {
      const bytes_view term = term_at(i);
      _trie.Add(term);
      AddBytes(seen, term);
    }
  }

  bool Gated() const noexcept { return _gated; }

  DictSections Finish();

 private:
  void FinishMasks(DictSections& sections) const;

  PrefixTrieBuilder _trie;
  std::vector<ByteSet> _seen;
  uint64_t _terms = 0;
  bool _gated = false;
};

}  // namespace irs::term_dict
