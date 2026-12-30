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

#include <cstddef>
#include <cstdint>
#include <limits>
#include <span>
#include <type_traits>
#include <utility>

#include "iresearch/index/features.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/index/merge/doc_map.hpp"
#include "iresearch/index/merge/progress.hpp"
#include "iresearch/utils/containers/free_memory.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/sort/radix_sort.hpp"

namespace irs {

struct MergedPostingsInput {
  TermPostings* it;
  const DocRemap* remap;
};

template<typename Inputs>
void OpenTermPostings(TrackedVector<MergedPostingsInput>& itrs, Inputs& inputs,
                      std::span<const size_t> group, bool positions) {
  itrs.clear();
  itrs.reserve(group.size());
  for (const auto i : group) {
    auto& input = inputs[i];
    SDB_ASSERT(input.it);
    SDB_ASSERT(input.postings);
    input.postings->Reset(input.it->cookie(), positions ? input.it->positions()
                                                        : PostingPositions{});
    itrs.push_back({.it = input.postings.get(), .remap = input.remap});
  }
}

class CompoundPostings : public TermPostings {
 public:
  static constexpr auto kProgressStepDocs = size_t{1} << size_t{14};

  explicit CompoundPostings(const MergeProgress& progress) noexcept
    : _progress(progress, kProgressStepDocs) {}

  template<typename Inputs>
  void Reset(Inputs& inputs, std::span<const size_t> group,
             IndexFeatures features) {
    _has_freq = IsSubsetOf(IndexFeatures::Freq, features);
    _has_pos = IsSubsetOf(IndexFeatures::Pos, features);
    OpenTermPostings(_iterators, inputs, group, _has_pos);
    _current_itr = 0;
    _at = 0;
    _size = 0;
  }

  void Clear() noexcept { _iterators.clear(); }

  bool Aborted() const noexcept { return !static_cast<bool>(_progress); }

  uint32_t NextDocs(doc_id_t* docs, uint32_t* freqs) final;

  void NextPositions(uint32_t* pos, uint32_t* offs_start, uint32_t* offs_len,
                     uint32_t n) final {
    SDB_ASSERT(_current_itr < _iterators.size());
    _iterators[_current_itr].it->NextPositions(pos, offs_start, offs_len, n);
  }

 private:
  uint32_t NextLive(TermPostings& it, const DocRemap& remap, doc_id_t* docs,
                    uint32_t* freqs);

  TrackedVector<MergedPostingsInput> _iterators;
  size_t _current_itr{0};
  ProgressTracker _progress;
  doc_id_t _docs[doc_limits::kBlockSize];
  uint32_t _freqs[doc_limits::kBlockSize];
  uint32_t _at{0};
  uint32_t _size{0};
  bool _has_freq{false};
  bool _has_pos{false};
};

class SortedPostings : public TermPostings {
 public:
  static constexpr auto kProgressStepDocs = CompoundPostings::kProgressStepDocs;

  explicit SortedPostings(const MergeProgress& progress) noexcept
    : _progress(progress, kProgressStepDocs) {}

  template<typename Inputs>
  void Reset(Inputs& inputs, std::span<const size_t> group,
             IndexFeatures features) {
    _has_freq = IsSubsetOf(IndexFeatures::Freq, features);
    _has_pos = IsSubsetOf(IndexFeatures::Pos, features);
    OpenTermPostings(_iterators, inputs, group, _has_pos);
    Block* const blocks = RoomFor(_blocks, group.size());
    _heads.resize(group.size());
    _lasts.resize(group.size());
    for (size_t i = 0; i != group.size(); ++i) {
      blocks[i].left = inputs[group[i]].it->cookie().docs_count;
      blocks[i].skip = 0;
      Fill(i);
    }
    _drained = kNone;
    _ready = {};
    _given = 0;
    _walked = 0;
    _positions = 0;
  }

  void Clear() noexcept {
    _iterators.clear();
    _heads.clear();
    _lasts.clear();
    _drained = kNone;
    _ready = {};
    _given = 0;
  }

  bool Aborted() const noexcept { return !static_cast<bool>(_progress); }

  uint32_t NextDocs(doc_id_t* docs, uint32_t* freqs) final;

  void NextPositions(uint32_t* pos, uint32_t* offs_start, uint32_t* offs_len,
                     uint32_t n) final;

 private:
  static constexpr size_t kNone = std::numeric_limits<size_t>::max();

  struct Block {
    doc_id_t docs[doc_limits::kBlockSize];
    uint32_t freqs[doc_limits::kBlockSize];
    uint64_t skips[doc_limits::kBlockSize];
    uint64_t skip;
    uint64_t left;
    uint32_t at;
    uint32_t size;
  };

  struct Place {
    uint32_t input;
    uint32_t at;

    static Place Of(uint64_t item) noexcept {
      const auto slot = static_cast<uint32_t>(item);
      return {.input = slot / doc_limits::kBlockSize,
              .at = slot % doc_limits::kBlockSize};
    }
  };

  void Fill(size_t input);
  void Gather();

  TrackedVector<MergedPostingsInput> _iterators;
  ScratchVector<Block> _blocks;
  ScratchVector<doc_id_t> _heads;
  ScratchVector<doc_id_t> _lasts;
  ordering::SortBuffer<uint64_t> _items;
  std::span<const uint64_t> _ready;
  ProgressTracker _progress;
  size_t _drained = kNone;
  size_t _given = 0;
  size_t _walked = 0;
  uint64_t _positions = 0;
  uint32_t _current = 0;
  bool _has_freq = false;
  bool _has_pos = false;
};

class ReorderedPostings : public TermPostings {
 public:
  static constexpr auto kProgressStepDocs = CompoundPostings::kProgressStepDocs;

  explicit ReorderedPostings(const MergeProgress& progress) noexcept
    : _progress(progress, kProgressStepDocs) {}

  static uint64_t SpareBytes(uint64_t docs) noexcept {
    return ordering::SortBuffer<Entry>::SpareBytes(docs);
  }
  static uint64_t EntryBytes(uint64_t docs, uint64_t positions,
                             IndexFeatures features) noexcept;

  template<typename Inputs>
  void Reset(Inputs& inputs, std::span<const size_t> group,
             IndexFeatures features) {
    _has_freq = IsSubsetOf(IndexFeatures::Freq, features);
    _has_pos = IsSubsetOf(IndexFeatures::Pos, features);
    _has_offs = _has_pos && IsSubsetOf(IndexFeatures::Offs, features);
    OpenTermPostings(_iterators, inputs, group, _has_pos);
    uint64_t term_docs = 0;
    uint64_t term_freq = 0;
    for (const auto i : group) {
      const auto& meta = inputs[i].it->cookie();
      term_docs += meta.docs_count;
      term_freq += meta.freq;
    }
    Load(term_docs, term_freq);
  }

  void Clear() noexcept {
    _iterators.clear();
    _entries = {};
    _sorting = {};
    containers::FreeMemory(_pos);
    containers::FreeMemory(_offs_start);
    containers::FreeMemory(_offs_len);
  }

  bool Aborted() const noexcept { return !static_cast<bool>(_progress); }

  uint32_t NextDocs(doc_id_t* docs, uint32_t* freqs) final;

  void NextPositions(uint32_t* pos, uint32_t* offs_start, uint32_t* offs_len,
                     uint32_t n) final;

 private:
  struct Entry {
    doc_id_t doc;
    uint32_t freq;
    uint64_t first;
  };

  void Load(uint64_t term_docs, uint64_t term_freq);
  void ReadPositions(TermPostings& it, uint64_t n);

  TrackedVector<MergedPostingsInput> _iterators;
  ordering::SortBuffer<Entry> _sorting;
  std::span<const Entry> _entries;
  ScratchVector<uint32_t> _pos;
  ScratchVector<uint32_t> _offs_start;
  ScratchVector<uint32_t> _offs_len;
  ProgressTracker _progress;
  size_t _next = 0;
  size_t _walk = 0;
  uint32_t _walk_at = 0;
  bool _has_freq = false;
  bool _has_pos = false;
  bool _has_offs = false;
};

template<MergedDocOrder Order>
using MergedPostingsOf =
  std::conditional_t<Order == MergedDocOrder::Concatenated, CompoundPostings,
                     std::conditional_t<Order == MergedDocOrder::Interleaved,
                                        SortedPostings, ReorderedPostings>>;

}  // namespace irs
