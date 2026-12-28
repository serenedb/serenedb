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

#include "iresearch/formats/index/term_dict_reader.hpp"

#include <absl/algorithm/container.h>

#include <array>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/formats/index/term_dict_cursor.hpp"
#include "iresearch/formats/posting/common.hpp"
#include "iresearch/formats/posting/reader.hpp"
#include "iresearch/index/segment_reader.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/small_vector.hpp"
#include "iresearch/utils/lower_bound.hpp"

namespace irs::term_dict {
namespace {

constexpr size_t kBatchTerms = 64;

uint32_t BlocksOf(const BlockStore& store, const FieldHead& head) {
  if (head.last_block < head.first_block ||
      head.last_block >= store.BlockCount()) {
    Corrupted("record", head.id);
  }
  return head.last_block - head.first_block + 1;
}

class TermIteratorImpl : public SeekTermIterator {
 public:
  explicit TermIteratorImpl(const TermReaderImpl& field) noexcept
    : _cursor{field} {}

  void ReadaheadUntil(uint32_t end) noexcept {
    _cursor.ReadaheadUntil(end, true);
  }

  Attribute* GetMutable(TypeInfo::type_id type) noexcept final {
    return type == irs::Type<TermAttr>::id() ? &_term : nullptr;
  }

  bytes_view value() const noexcept final { return _term.value; }

  bool next() final {
    if (!Step([&] { return _cursor.Advance(); })) {
      return false;
    }
    _term.value = _cursor.Term();
    return true;
  }

  bool skip() final {
    return Step([&] { return _cursor.Skip(); });
  }

  void read() final {
    _cursor.Entries().Materialize();
    _term.value = _cursor.Term();
  }

  SeekResult seek_ge(bytes_view term) final { return Seek(term); }

  bool seek(bytes_view term) final { return Seek(term) == SeekResult::Found; }

  const PostingMeta& cookie() const final { return _cursor.Meta(); }

  PostingPositions positions() const final { return _cursor.Positions(); }

 private:
  template<typename Advance>
  bool Step(Advance&& advance) {
    switch (_position) {
      case Position::After:
        return false;
      case Position::Before:
        _cursor.First();
        break;
      case Position::At:
        if (!advance()) {
          return End();
        }
        break;
    }
    _position = Position::At;
    return true;
  }

  SeekResult Seek(bytes_view term) {
    const auto result = _cursor.SeekGe(term);
    if (result == SeekResult::End) {
      End();
      return result;
    }
    _position = Position::At;
    _term.value = _cursor.Term();
    return result;
  }

  bool End() noexcept {
    _position = Position::After;
    _term.value = {};
    return false;
  }

  mutable Cursor _cursor;
  TermAttr _term;
  Position _position = Position::Before;
};

IRS_NO_INLINE void WalkBatch(const TermReaderImpl& field, uint32_t block,
                             uint32_t end, size_t i, size_t count,
                             TermReader::TermAt term,
                             TermReader::FoundTerm found) {
  Cursor cursor{field};
  cursor.ReadaheadUntil(end, true);
  auto& entries = cursor.Entries();
  const auto prefix = field.KeyPrefix();
  PaddedKey padded;
  while (i != count) {
    cursor.Load(block);
    while (i != count) {
      SDB_ASSERT(i == 0 || term(i - 1) <= term(i));
      const auto probe = padded.Assign(prefix, term(i));
      if (!entries.LowerBound(probe)) {
        break;
      }
      if (entries.Shared() == probe.size &&
          entries.Key().size() == probe.size) {
        found(i, cursor.Meta(), [&] { return cursor.Positions(); });
      }
      const auto next = entries.Key().substr(prefix.size());
      i = GallopIndex(i + 1, count, [&](size_t j) { return term(j) < next; });
    }
    const uint32_t walked = block;
    i = GallopIndex(i, count, [&](size_t j) {
      const uint32_t holding = field.Index().BlockOf(term(j));
      if (holding == walked) {
        return true;
      }
      block = holding;
      return false;
    });
  }
}

}  // namespace

TermReaderImpl::TermReaderImpl(const SegmentReader& owner, FieldHead&& head,
                               bytes_view prefix,
                               std::span<const TermReaderImpl> levels)
  : _owner{&owner},
    _meta{head.id, head.features},
    _terms{head.term_count},
    _docs{head.doc_count},
    _index{prefix,
           std::move(head.min),
           std::move(head.max),
           BlocksOf(owner.Store(), head),
           GatesTerms(head.member, head.width),
           std::move(head.index)},
    _total_term_freq{head.text.total_freq},
    _has_score_bounds{head.text.has_score_bounds},
    _range_levels{levels} {
  _meta.norm = head.text.norm;
  _meta.dict = {.layout = head.layout, .member = head.member};

  SDB_ASSERT(head.term_count > 1);
  if (head.width > kMaxStride) {
    Corrupted("record", head.id);
  }
  key_width = head.width;
  single_valued = head.single_valued;
  _first_block = head.first_block;
  _first_entry = head.first_entry;
  _first_record = head.first_record;
  _last_entry = head.last_entry;
  if (const auto& table = head.fsst_table; !table.empty()) {
    _fsst = std::make_unique<fsst::Decoder>();
    const auto consumed = fsst::Import(
      *_fsst, reinterpret_cast<const uint8_t*>(table.data()), table.size());
    if (consumed != table.size()) {
      Corrupted("FSST table", head.id);
    }
  }
}

uint64_t TermReaderImpl::MemoryBytes() const noexcept {
  return sizeof(TermReaderImpl) + _index.MemoryBytes() +
         (_fsst ? sizeof(fsst::Decoder) : 0);
}

uint64_t TermReaderImpl::CountTerms(bytes_view from, bytes_view to) const {
  if (max() < from || (!to.empty() && to <= min())) {
    return 0;
  }
  if (from <= min() && (to.empty() || max() < to)) {
    return _terms;
  }
  struct Place {
    uint32_t block;
    uint32_t entry;
  };
  const Place end{.block = Blocks() - 1, .entry = LastEntry() + 1};
  Cursor cursor{*this};
  const auto place_of = [&](bytes_view term) -> Place {
    if (cursor.SeekGe(term) == SeekResult::End) {
      return end;
    }
    return {.block = cursor.BlockIndex(), .entry = cursor.Entries().Entry()};
  };
  const auto first =
    from <= min() ? Place{.block = 0, .entry = FirstEntry()} : place_of(from);
  const auto last = to.empty() ? end : place_of(to);
  if (last.block <= first.block) {
    return last.block == first.block && first.entry < last.entry
             ? last.entry - first.entry
             : 0;
  }
  PinnedRange pinned;
  const uint64_t head = BlockEntries(Block(first.block, pinned)) - first.entry;
  const uint64_t between = last.block - first.block - 1;
  return std::min(_terms, head + _terms * between / Blocks() + last.entry);
}

void TermReaderImpl::SampleRuns(
  bytes_view from, bytes_view to, uint64_t runs,
  absl::FunctionRef<bool(std::span<const bytes_view>)> visit) const {
  if (max() < from || (!to.empty() && to <= min())) {
    return;
  }
  Cursor cursor{*this};
  if (from <= min()) {
    cursor.Start(0);
  } else {
    cursor.SeekGe(from);
  }
  const uint32_t begin = cursor.BlockIndex();
  const uint32_t end = _index.BlockEnd(to);
  if (end <= begin) {
    return;
  }
  const uint64_t blocks = end - begin;
  const auto step = std::max<uint64_t>(1, blocks / runs);
  if (blocks > 1) {
    std::vector<duckdb::FileRange> sampled;
    sampled.reserve(blocks / step + 1);
    for (uint64_t block = begin; block < end; block += step) {
      const uint64_t offset = BlockOffset(block);
      sampled.push_back(
        {.offset = offset, .size = BlockOffset(block + 1) - offset});
    }
    Store().Input().Hint(sampled);
  }
  std::array<bstring, kSampledRun> keys;
  std::array<bytes_view, kSampledRun> run;
  for (uint64_t block = begin; block < end; block += step) {
    if (block != begin) {
      cursor.Start(static_cast<uint32_t>(block));
    }
    const bool below = to.empty() || block + 1 != end;
    size_t n = 0;
    while (below || cursor.Term() < to) {
      keys[n].assign(cursor.Term());
      run[n] = keys[n];
      if (++n == kSampledRun || cursor.AtBlockEnd()) {
        break;
      }
      cursor.Advance();
    }
    if (n == 0 || !visit({run.data(), n})) {
      return;
    }
  }
}

void TermReaderImpl::SampleKeys(
  uint64_t step, uint64_t offset,
  absl::FunctionRef<void(bytes_view, bytes_view, uint64_t)> visit) const {
  SDB_ASSERT(step != 0);
  const uint32_t blocks = Blocks();
  PinnedRange pinned;
  const auto entries_of = [&](uint32_t block) -> uint64_t {
    const uint64_t first = block == 0 ? FirstEntry() : 0;
    const uint64_t stop = BlockEntries(Block(block, pinned));
    if (stop <= first) {
      Corrupted("block entry count", _meta.id);
    }
    return stop - first;
  };
  uint32_t block = 0;
  uint64_t block_start = 0;
  uint64_t block_entries = entries_of(0);
  Cursor cursor{*this};
  bool started = false;
  uint64_t at = 0;
  const auto move_to = [&](uint64_t rank) {
    while (block_start + block_entries <= rank) {
      block_start += block_entries;
      if (++block == blocks) {
        Corrupted("block entry count", _meta.id);
      }
      block_entries = entries_of(block);
    }
    if (!started || cursor.BlockIndex() != block) {
      cursor.Start(block);
      started = true;
      at = block_start;
    }
    for (; at != rank; ++at) {
      cursor.Advance();
    }
  };
  bstring before;
  for (uint64_t rank = 0, next = offset; rank < size();) {
    while (next <= rank) {
      next += step;
    }
    const uint64_t end = std::min<uint64_t>(next, size());
    if (rank == 0) {
      move_to(0);
    } else {
      move_to(rank - 1);
      before.assign(cursor.Term());
      cursor.Advance();
      ++at;
    }
    visit(before, cursor.Term(), end - rank);
    rank = end;
  }
}

void TermReaderImpl::HintBlock(uint32_t block) const noexcept {
  if (!Store().Mapped()) {
    return;
  }
  const uint64_t offset = BlockOffset(block);
  const uint64_t size = BlockOffset(block + 1) - offset;
  if (size <= kPage) {
    return;
  }
  const auto& in = Store().Input();
  if (in.Warm(offset, size) == size && !duckdb::PageResidency::Poll(kPage)) {
    return;
  }
  in.Prefetch(offset, size);
  in.MarkWarm(offset, size);
}

bool TermReaderImpl::Prefetch(bytes_view term) const {
  if (Excludes(term)) {
    return false;
  }
  const uint32_t block = _index.BlockOf(term);
  return PrefetchBlocks(block, block + 1);
}

bool TermReaderImpl::PrefetchRange(bytes_view from, bytes_view to) const {
  if (max() < from || (!to.empty() && to <= min())) {
    return false;
  }
  return PrefetchBlocks(_index.BlockOf(from), _index.BlockEnd(to));
}

bool TermReaderImpl::PrefetchBlocks(uint32_t begin,
                                    uint32_t end) const noexcept {
  const uint64_t offset = BlockOffset(begin);
  return Store().Input().Hint(offset, BlockOffset(end) - offset);
}

const byte_type* TermReaderImpl::PinBlock(size_t block,
                                          PinnedRange& pinned) const {
  const auto& in = Store().Input();
  const uint64_t offset = BlockOffset(block);
  const uint64_t end = BlockOffset(block + 1);
  if (offset < pinned.start || end - pinned.start > pinned.pinned.Size()) {
    const uint64_t cached = in.BlockSize();
    const uint64_t first = offset - offset % cached;
    const uint64_t last = std::min(first + cached, in.GetSize());
    pinned.start = end <= last ? first : offset;
    pinned.pinned = in.Pin(pinned.start, std::max(end, last) - pinned.start);
  }
  return pinned.pinned.Ptr() + (offset - pinned.start);
}

SeekTermIterator::ptr TermReaderImpl::iterator() const {
  return std::make_unique<TermIteratorImpl>(*this);
}

SeekTermIterator::ptr TermReaderImpl::IteratorUntil(bytes_view upper) const {
  auto it = std::make_unique<TermIteratorImpl>(*this);
  if (!upper.empty() && !OneBlock()) {
    it->ReadaheadUntil(_index.BlockEnd(upper));
  }
  return it;
}

void TermReaderImpl::VisitRecords(RecordVisitor visit) const {
  BlockStream stream{Blocks()};
  RecordCursor records{_meta.index_features};
  PinnedRange pinned;
  for (uint32_t from = kNoBlock, block = 0; block != Blocks(); from = block++) {
    stream.Enter(*this, from, block);
    const auto view = Parse(Block(block, pinned), Fsst());
    const uint32_t end = block + 1 == Blocks() ? _last_entry + 1 : view.count;
    records.Reset();
    for (uint32_t entry = block == 0 ? _first_entry : 0; entry != end;
         ++entry) {
      visit(records.Read(*this, view, block, entry));
    }
  }
}

bool TermReaderImpl::Excludes(bytes_view term) const noexcept {
  return term < min() || max() < term ||
         (key_width != 0 && term.size() != key_width);
}

PostingMeta TermReaderImpl::Lookup(bytes_view term) const {
  if (Excludes(term)) {
    return {};
  }
  const uint32_t block = _index.BlockHolding(term);
  if (block == kNoBlock) {
    return {};
  }
  HintBlock(block);
  PinnedRange pinned;
  const auto view = Parse(Block(block, pinned), Fsst());
  PaddedKey padded;
  uint32_t from = 0;
  const auto [entry, equal] =
    Find(view, padded.Assign(KeyPrefix(), term), Fsst(), from);
  if (!equal) {
    return {};
  }
  RecordCursor records{meta().index_features};
  return records.Read(*this, view, block, entry);
}

void TermReaderImpl::LookupBatch(size_t count, TermAt term,
                                 FoundTerm found) const {
  constexpr size_t kDenseBatch = 64;
  constexpr size_t kDenseTerms = 4;
  auto i = GallopIndex(0, count, [&](size_t j) { return term(j) < min(); });
  if (i != count && max() < term(count - 1)) {
    count = GallopIndex(i, count, [&](size_t j) { return !(max() < term(j)); });
  }
  if (count - i >= kDenseBatch) {
    const uint32_t first = _index.BlockOf(term(i));
    const uint32_t end = _index.BlockOf(term(count - 1)) + 1;
    if (end - first <= (count - i) / kDenseTerms) {
      WalkBatch(*this, first, end, i, count, term, found);
      return;
    }
  }

  struct Run {
    uint32_t block;
    uint32_t begin;
    uint32_t end;
  };
  const auto& in = Store().Input();
  const auto extent = [&](uint32_t block) -> duckdb::FileRange {
    const uint64_t offset = BlockOffset(block);
    return {.offset = offset, .size = BlockOffset(block + 1) - offset};
  };
  const auto hint = [&](std::span<const Run> runs) {
    containers::SmallVector<duckdb::FileRange, kBatchTerms> blocks;
    for (const auto& run : runs) {
      blocks.push_back(extent(run.block));
    }
    in.Hint(blocks);
  };

  containers::SmallVector<Run, kBatchTerms> runs;
  PrefixTrie::Finger finger;
  for (; i != count; ++i) {
    const auto value = term(i);
    SDB_ASSERT(i == 0 || term(i - 1) <= value);
    if (key_width != 0 && value.size() != key_width) {
      continue;
    }
    const uint32_t block = _index.BlockHolding(value, finger);
    if (block == kNoBlock) {
      continue;
    }
    const auto at = static_cast<uint32_t>(i);
    if (!runs.empty() && runs.back().block == block && runs.back().end == at) {
      ++runs.back().end;
      continue;
    }
    runs.push_back({.block = block, .begin = at, .end = at + 1});
  }
  if (runs.empty()) {
    return;
  }
  const bool ahead = runs.size() > 1;
  if (!ahead) {
    HintBlock(runs.front().block);
  } else if (!absl::c_all_of(runs, [&](const Run& run) {
               const auto range = extent(run.block);
               return in.IsResident(range.offset, range.size);
             })) {
    hint(runs);
  }

  PinnedRange pinned;
  PaddedKey padded;
  BlockView view;
  RecordCursor records{meta().index_features};
  uint32_t opened = kNoBlock;
  uint32_t from = 0;
  const auto find = [&](size_t j, uint32_t& start) {
    return Find(view, padded.Assign(KeyPrefix(), term(j)), Fsst(), start);
  };
  for (const auto& run : runs) {
    if (ahead && duckdb::PageResidency::Poll(kPage)) {
      hint({&run, runs.data() + runs.size()});
    }
    if (run.block != opened) {
      opened = run.block;
      from = 0;
      view = Parse(Block(opened, pinned), Fsst());
      records.Reset();
    }
    size_t end = run.end;
    uint32_t gap = kNoEntry;
    for (size_t j = run.begin; j != end; ++j) {
      const auto [entry, equal] = find(j, from);
      if (equal) {
        found(j,
              records.Holds(entry) ? records.Meta()
                                   : records.Read(*this, view, opened, entry),
              [&] { return records.Positions(); });
        continue;
      }
      if (j == run.begin && end - j > 2) {
        auto start = from;
        if (const auto last = find(end - 1, start); !last.equal) {
          gap = last.entry;
          --end;
        }
      }
      if (entry == gap) {
        break;
      }
    }
  }
}

void TermReaderImpl::ReadDocs(bytes_view term, Acceptor acceptor) const {
  ReadPostingDocs(*this, Lookup(term), acceptor);
}

void TermReaderImpl::ReadDocs(const PostingMeta& meta,
                              Acceptor acceptor) const {
  ReadPostingDocs(*this, meta, acceptor);
}

PostingsHandles TermReaderImpl::Handles() const noexcept {
  return _owner->Postings().Handles();
}

}  // namespace irs::term_dict
