////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2027 SereneDB GmbH, Berlin, Germany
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

#include <absl/base/optimization.h>
#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <numeric>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/formats/posting/block_codec.hpp"
#include "iresearch/formats/posting/common.hpp"
#include "iresearch/search/bitset/storage.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/sync/blocking_once.hpp"
#include "iresearch/utils/sync/joint_work.hpp"

namespace irs::detail {

struct FoldSplit {
  size_t long_lists = 0;
  uint32_t fillers = 0;
  uint32_t parts = 0;
  uint32_t ranges = 0;
  doc_id_t range_docs = 0;
  bool has_marks = false;
  std::vector<doc_id_t> begins;
};

class JointFold {
 public:
  static constexpr uint32_t kMostRanges = 64;

  class Splitter;

  template<typename ReadPart, typename ReadRange>
  void Join(doc_id_t docs_count, const FoldSplit& split, ReadPart&& read_part,
            ReadRange&& read_range);

  bool Failed() const noexcept { return _parts.Failed() || _fills.Failed(); }

  std::shared_ptr<const BitsetStorage> Publish() const {
    _set->Trim();
    return _set;
  }

 private:
  struct Chunk {
    static constexpr uint32_t kCapacity = 1024;

    uint32_t size = 0;
    bool is_marked = false;
    doc_id_t docs[kCapacity + doc_limits::kBlockSize];
  };

  using ChunkPtr = std::unique_ptr<Chunk>;
  using Chunks = std::vector<ChunkPtr>;

  struct ABSL_CACHELINE_ALIGNED Range {
    absl::Mutex mutex;
    Chunks waiting ABSL_GUARDED_BY(mutex);
    bool is_filling ABSL_GUARDED_BY(mutex) = false;
    bool is_cleared = false;
  };

  uint64_t BeginOf(uint32_t at) const noexcept {
    const uint64_t end = _set->End();
    if (_begins.empty()) {
      return std::min(uint64_t{at} * _range_docs, end);
    }
    return at < _begins.size() ? static_cast<uint64_t>(_begins[at]) : end;
  }

  void Add(uint32_t at, ChunkPtr chunk, Chunks& spare) {
    constexpr size_t kMostWaiting = 16;
    auto& range = _ranges[at];
    Chunks full;
    {
      absl::MutexLock lock{&range.mutex};
      range.waiting.push_back(std::move(chunk));
      if (range.waiting.size() < kMostWaiting || range.is_filling) {
        return;
      }
      full.swap(range.waiting);
      range.is_filling = true;
    }
    Fill(at, full, spare);
    absl::MutexLock lock{&range.mutex};
    range.is_filling = false;
  }

  uint64_t FirstWord(uint32_t at) const noexcept {
    const auto begin = BeginOf(at);
    return begin == static_cast<uint64_t>(_set->End())
             ? _set->Alloc()
             : begin / BitsetStorage::kBits;
  }

  void Clear(uint32_t at) noexcept {
    for (auto* set : {_set.get(), _set->Marked()}) {
      if (set) {
        auto* const words = set->Words();
        std::fill(words + FirstWord(at), words + FirstWord(at + 1),
                  uint64_t{0});
      }
    }
  }

  void FillWaiting(uint32_t at) {
    Chunks waiting;
    {
      auto& range = _ranges[at];
      absl::MutexLock lock{&range.mutex};
      waiting.swap(range.waiting);
    }
    Chunks spare;
    Fill(at, waiting, spare);
  }

  void Fill(uint32_t at, Chunks& chunks, Chunks& spare) {
    if (!std::exchange(_ranges[at].is_cleared, true)) {
      Clear(at);
    }
    for (auto& chunk : chunks) {
      auto* const words = (chunk->is_marked ? _set->Marked() : &*_set)->Words();
      const auto mark = [&](doc_id_t doc) IRS_FORCE_INLINE {
        const uint32_t bit = doc;
        SetBit(words[bit / BitsetStorage::kBits], bit % BitsetStorage::kBits);
      };
      const auto* const docs = chunk->docs;
      const auto size = std::exchange(chunk->size, 0);
      uint32_t i = 0;
      for (; i + doc_limits::kBlockSize <= size; i += doc_limits::kBlockSize) {
        VisitDocs<doc_limits::kBlockSize>(
          doc_limits::kBlockSize,
          [&](uint32_t k) IRS_FORCE_INLINE { mark(docs[i + k]); });
      }
      for (; i != size; ++i) {
        mark(docs[i]);
      }
      spare.push_back(std::move(chunk));
    }
  }

  BlockingOnce _begin;
  std::shared_ptr<BitsetStorage> _set;
  std::unique_ptr<Range[]> _ranges;
  std::vector<doc_id_t> _begins;
  doc_id_t _range_docs = 0;
  std::atomic_uint32_t _flushes = 0;
  JointWork _parts;
  JointWork _fills;
};

class JointFold::Splitter {
 public:
  static constexpr bool kOrdered = true;

  explicit Splitter(JointFold& fold) noexcept
    : _fold{fold},
      _shift{std::countr_zero(static_cast<uint32_t>(fold._range_docs))} {
    SDB_ASSERT(std::has_single_bit(static_cast<uint32_t>(fold._range_docs)));
  }

  Splitter(const Splitter&) = delete;
  Splitter& operator=(const Splitter&) = delete;

  IRS_FORCE_INLINE void Begin(const auto& term) noexcept {
    if constexpr (requires { term.is_marked; }) {
      _is_marked = term.is_marked;
    }
  }

  IRS_FORCE_INLINE void Run(doc_id_t prev, uint32_t len) {
    SDB_ASSERT(len <= doc_limits::kBlockSize);
    std::iota(_docs, _docs + len, prev + 1);
    Docs<std::dynamic_extent>(_docs, len);
  }

  IRS_FORCE_INLINE void Bitset(doc_id_t prev,
                               const UnalignedWord* IRS_RESTRICT src,
                               uint32_t n, doc_id_t) {
    const auto* const end = block_codec::MaterializeBitset(prev, src, n, _docs);
    Docs<std::dynamic_extent>(_docs, static_cast<uint32_t>(end - _docs));
  }

  IRS_FORCE_INLINE void Doc(doc_id_t doc) {
    Docs<std::dynamic_extent>(&doc, 1);
  }

  template<size_t>
  IRS_FORCE_INLINE void Docs(const doc_id_t* IRS_RESTRICT docs, uint32_t len) {
    for (uint32_t i = 0; i != len;) {
      const auto at = static_cast<uint32_t>(docs[i]) >> _shift;
      const auto end = (at + 1) << _shift;
      auto& chunk = _own[_is_marked][at];
      if (!chunk) [[unlikely]] {
        chunk = MakeChunk();
      }
      const auto first = i;
      auto* IRS_RESTRICT out = chunk->docs + chunk->size;
      do {
        *out++ = docs[i];
      } while (++i != len && static_cast<uint32_t>(docs[i]) < end);
      chunk->size += i - first;
      if (chunk->size >= Chunk::kCapacity) [[unlikely]] {
        _fold.Add(at, std::move(chunk), _spare);
      }
    }
  }

  void Flush(uint32_t ranges) {
    const auto first =
      _fold._flushes.fetch_add(ranges / 3 + 1, std::memory_order_relaxed);
    for (uint32_t i = 0; i != ranges; ++i) {
      const auto at = (first + i) % ranges;
      for (auto& own : _own) {
        if (own[at]) {
          _fold.Add(at, std::move(own[at]), _spare);
        }
      }
    }
  }

 private:
  IRS_NO_INLINE ChunkPtr MakeChunk() {
    ChunkPtr chunk;
    if (_spare.empty()) {
      chunk = std::make_unique_for_overwrite<Chunk>();
    } else {
      chunk = std::move(_spare.back());
      _spare.pop_back();
    }
    chunk->is_marked = _is_marked;
    return chunk;
  }

  JointFold& _fold;
  const int _shift;
  bool _is_marked = false;
  std::array<std::array<ChunkPtr, kMostRanges>, 2> _own;
  Chunks _spare;
  doc_id_t _docs[doc_limits::kBlockSize + doc_limits::kDocsSlack];
};

template<typename ReadPart, typename ReadRange>
void JointFold::Join(doc_id_t docs_count, const FoldSplit& split,
                     ReadPart&& read_part, ReadRange&& read_range) {
  SDB_ASSERT(split.ranges <= kMostRanges);
  _begin.Call([&] {
    _ranges = std::make_unique<Range[]>(split.ranges);
    _begins = split.begins;
    _range_docs = split.range_docs;
    _set =
      BitsetStorage::Share(BitsetStorage{docs_count, memory::kAllocateOnly},
                           /*finds_windows=*/true);
    if (split.has_marks) {
      _set->Mark(BitsetStorage{docs_count, memory::kAllocateOnly});
    }
  });
  _parts.Join(split.parts, split.fillers, [&](auto&& next) {
    Splitter docs{*this};
    for (auto part = next(1); part < split.parts; part = next(1)) {
      read_part(part, docs);
    }
    docs.Flush(split.ranges);
  });
  if (_parts.Failed()) {
    return;
  }
  _fills.Join(split.ranges, split.ranges, [&](auto&& next) {
    uint32_t count = 1;
    for (auto at = next(count); at < split.ranges; at = next(count)) {
      const auto end = std::min(at + count, split.ranges);
      for (auto range = at; range != end; ++range) {
        FillWaiting(range);
      }
      read_range(static_cast<doc_id_t>(BeginOf(at)),
                 static_cast<doc_id_t>(BeginOf(end)), *_set);
      if (split.has_marks) {
        _set->AddMarked(FirstWord(at), FirstWord(end));
      }
      if (split.parts == 0) {
        count = _fills.ShareOfRest(split.ranges);
      }
    }
  });
}

}  // namespace irs::detail
