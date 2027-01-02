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
#include <variant>
#include <vector>

#include "iresearch/analysis/token_batch.hpp"
#include "iresearch/index/features.hpp"
#include "iresearch/index/inverter/packed_column.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/noncopyable.hpp"

namespace irs {

using LogColumn = PackedU32Column;

constexpr TokenLayout LayoutFromFeatures(IndexFeatures features) noexcept {
  if (IndexFeatures::None == (features & IndexFeatures::Pos)) {
    return TokenLayout::Terms;
  }
  if (IndexFeatures::None == (features & IndexFeatures::Offs)) {
    return TokenLayout::TermsPos;
  }
  return TokenLayout::TermsPosOffs;
}

class RunLog {
 public:
  struct Run {
    doc_id_t first_doc;
    uint32_t ndocs;
  };

  explicit RunLog(duckdb::ArenaAllocator& blocks) : _doc_tokens{blocks} {}

  IRS_FORCE_INLINE void BeginDoc(doc_id_t doc) {
    if (!_runs.empty()) {
      auto& run = _runs.back();
      const doc_id_t last_doc = run.first_doc + run.ndocs - 1;
      if (doc == last_doc) {
        return;
      }
      SDB_ASSERT(doc > last_doc);
      const auto gap = doc - last_doc - 1;
      if (gap <= kMaxBridgedGap) {
        run.ndocs += gap + 1;
        for (doc_id_t k = 0; k <= gap; ++k) {
          _doc_tokens.Push(0);
        }
        return;
      }
    }
    _runs.push_back({doc, 1});
    _doc_tokens.Push(0);
  }

  void AddTokens(uint32_t n) { _doc_tokens.IncBack(n); }

  size_t DocCount() const noexcept { return _doc_tokens.Size(); }
  uint32_t LastTokens() const noexcept { return _doc_tokens.Back(); }

  std::span<const Run> Runs() const noexcept {
    return {_runs.data(), _runs.size()};
  }
  const LogColumn& DocTokens() const noexcept { return _doc_tokens; }

  size_t Memory() const noexcept {
    return _runs.capacity() * sizeof(Run) + _doc_tokens.Memory();
  }

 private:
  static constexpr doc_id_t kMaxBridgedGap = 7;

  TrackedVector<Run> _runs;
  LogColumn _doc_tokens;
};

class LogBits {
 public:
  bool Test(size_t i) const noexcept {
    const auto word = i / kBits;
    return word < _words.size() && ((_words[word] >> (i % kBits)) & 1);
  }

  IRS_FORCE_INLINE void Set(size_t i) {
    const auto word = i / kBits;
    if (word >= _words.size()) {
      _words.resize(word + 1, 0);
    }
    _words[word] |= uint64_t{1} << (i % kBits);
  }

  size_t Memory() const noexcept {
    return _words.capacity() * sizeof(uint64_t);
  }

 private:
  static constexpr size_t kBits = BitsRequired<uint64_t>();

  TrackedVector<uint64_t> _words;
};

struct LogEntry {
  uint32_t begin;
  uint32_t count;
  uint32_t len;
  uint32_t refs;
};

class PostingLogBase : util::Noncopyable {
 public:
  uint64_t Size() const noexcept { return _term_ids.Size() + _ref_tokens; }

  std::span<const RunLog::Run> Runs() const noexcept { return _runlog.Runs(); }
  const LogColumn& DocTokens() const noexcept { return _runlog.DocTokens(); }
  const LogColumn& TermIds() const noexcept { return _term_ids; }

  bool DocRef(size_t doc_idx) const noexcept { return _ref_docs.Test(doc_idx); }
  const LogColumn& Refs() const noexcept { return _refs; }
  std::span<const LogEntry> Entries() const noexcept {
    return {_entries.data(), _entries.size()};
  }
  std::span<const uint32_t> EntryIds() const noexcept {
    return {_entry_ids.data(), _entry_ids.size()};
  }

  uint32_t EntryCount() const noexcept {
    return static_cast<uint32_t>(_entries.size());
  }
  LogEntry& EntryAt(uint32_t e) noexcept { return _entries[e]; }

  void AddEntries(uint32_t n) { _entries.resize(_entries.size() + n); }

  void OpenEntry(uint32_t e) noexcept {
    _entries[e].begin = static_cast<uint32_t>(_entry_ids.size());
  }

  IRS_FORCE_INLINE void PushRef(doc_id_t doc, uint32_t e) {
    auto& entry = _entries[e];
    _runlog.BeginDoc(doc);
    SDB_ASSERT(_runlog.LastTokens() == 0);
    _runlog.AddTokens(entry.count);
    _ref_docs.Set(_runlog.DocCount() - 1);
    _refs.Push(e);
    ++entry.refs;
    _ref_tokens += entry.count;
  }

  size_t BookkeepingMemory() const noexcept {
    return _runlog.Memory() + _term_ids.Memory() + _refs.Memory() +
           _ref_docs.Memory() + _entries.capacity() * sizeof(LogEntry) +
           _entry_ids.capacity() * sizeof(uint32_t);
  }

 protected:
  explicit PostingLogBase(duckdb::ArenaAllocator& blocks)
    : _term_ids{blocks}, _runlog{blocks}, _refs{blocks} {}

  void AppendEntryIds(uint32_t e, const uint32_t* ids, uint32_t n) {
    _entry_ids.insert(_entry_ids.end(), ids, ids + n);
    _entries[e].count += n;
  }

  LogColumn _term_ids;
  RunLog _runlog;
  LogColumn _refs;
  LogBits _ref_docs;
  TrackedVector<LogEntry> _entries;
  TrackedVector<uint32_t> _entry_ids;
  uint64_t _ref_tokens = 0;
};

class PostingLogPosBase : public PostingLogBase {
 public:
  bool DocExplicit(size_t doc_idx) const noexcept {
    return _explicit_docs.Test(doc_idx);
  }

  bool CurrentDocExplicit() const noexcept {
    return _runlog.DocCount() && DocExplicit(_runlog.DocCount() - 1);
  }

  const LogColumn& Pos() const noexcept { return _pos; }
  bool EntryPosDense() const noexcept { return _entry_pos_dense; }
  std::span<const uint32_t> EntryPos() const noexcept {
    return {_entry_pos.data(), _entry_pos.size()};
  }
  uint32_t EntryLastPos(const LogEntry& entry) const noexcept {
    SDB_ASSERT(entry.count != 0);
    return _entry_pos_dense ? entry.count
                            : _entry_pos[entry.begin + entry.count - 1];
  }

  size_t BookkeepingMemory() const noexcept {
    return PostingLogBase::BookkeepingMemory() + _pos.Memory() +
           _explicit_docs.Memory() + _entry_pos.capacity() * sizeof(uint32_t);
  }

  void AppendEntry(uint32_t e, const uint32_t* ids, uint32_t n,
                   const uint32_t* pos, uint32_t dense_from) {
    if (pos && _entry_pos_dense) {
      _entry_pos.reserve(_entry_ids.size() + n);
      for (const auto& entry : _entries) {
        for (uint32_t i = 1; i <= entry.count; ++i) {
          _entry_pos.push_back(i);
        }
      }
      _entry_pos_dense = false;
    }
    if (pos) {
      _entry_pos.insert(_entry_pos.end(), pos, pos + n);
    } else if (!_entry_pos_dense) {
      for (uint32_t i = 1; i <= n; ++i) {
        _entry_pos.push_back(dense_from + i);
      }
    }
    AppendEntryIds(e, ids, n);
  }

 protected:
  explicit PostingLogPosBase(duckdb::ArenaAllocator& blocks)
    : PostingLogBase{blocks}, _pos{blocks} {}

  IRS_FORCE_INLINE void PushPos(uint32_t abs) {
    _pos.Push(abs - _pos_prev);
    _pos_prev = abs;
  }

  void PromoteCurrentDoc() {
    const size_t ord = _runlog.DocCount() - 1;
    if (_explicit_docs.Test(ord)) {
      return;
    }
    _explicit_docs.Set(ord);
    _pos_prev = 0;
    for (uint32_t i = 1, k = _runlog.LastTokens(); i <= k; ++i) {
      PushPos(i);
    }
  }

  enum class PosRoute {
    Skip,
    WriteExplicit,
  };

  IRS_FORCE_INLINE PosRoute RoutePos(bool dense, uint32_t pos_base, size_t n) {
    if (dense) {
      if (CurrentDocExplicit()) [[unlikely]] {
        for (size_t i = 1; i <= n; ++i) {
          PushPos(pos_base + static_cast<uint32_t>(i));
        }
      }
      return PosRoute::Skip;
    }
    PromoteCurrentDoc();
    return PosRoute::WriteExplicit;
  }

  IRS_FORCE_INLINE void PushOne(doc_id_t doc, uint32_t term_id, uint32_t pos) {
    _runlog.BeginDoc(doc);
    _term_ids.Push(term_id);
    RoutePos(true, pos - 1, 1);
    _runlog.AddTokens(1);
  }

  void PushBatch(doc_id_t doc, std::span<const uint32_t> term_ids, bool dense,
                 std::span<const uint32_t> pos, uint32_t pos_base) {
    _runlog.BeginDoc(doc);
    _term_ids.PushN(term_ids.data(), term_ids.size());
    if (RoutePos(dense, pos_base, term_ids.size()) == PosRoute::WriteExplicit) {
      SDB_ASSERT(pos.size() == term_ids.size());
      _pos_prev = _pos.PushNDelta(pos.data(), pos.size(), pos_base, _pos_prev);
    }
    _runlog.AddTokens(static_cast<uint32_t>(term_ids.size()));
  }

  LogColumn _pos;
  LogBits _explicit_docs;
  TrackedVector<uint32_t> _entry_pos;
  uint32_t _pos_prev = 0;
  bool _entry_pos_dense = true;
};

template<TokenLayout L>
class PostingLog;

template<>
class PostingLog<TokenLayout::Terms> final : public PostingLogBase {
 public:
  static constexpr TokenLayout kLayout = TokenLayout::Terms;

  explicit PostingLog(duckdb::ArenaAllocator& blocks)
    : PostingLogBase{blocks} {}

  IRS_FORCE_INLINE void PushOne(doc_id_t doc, uint32_t term_id) {
    _runlog.BeginDoc(doc);
    _term_ids.Push(term_id);
    _runlog.AddTokens(1);
  }

  void PushBatch(doc_id_t doc, std::span<const uint32_t> term_ids) {
    _runlog.BeginDoc(doc);
    _term_ids.PushN(term_ids.data(), term_ids.size());
    _runlog.AddTokens(static_cast<uint32_t>(term_ids.size()));
  }

  void AppendEntry(uint32_t e, const uint32_t* ids, uint32_t n) {
    AppendEntryIds(e, ids, n);
  }
};

template<>
class PostingLog<TokenLayout::TermsPos> final : public PostingLogPosBase {
 public:
  static constexpr TokenLayout kLayout = TokenLayout::TermsPos;

  explicit PostingLog(duckdb::ArenaAllocator& blocks)
    : PostingLogPosBase{blocks} {}

  using PostingLogPosBase::PushBatch;
  using PostingLogPosBase::PushOne;
};

template<>
class PostingLog<TokenLayout::TermsPosOffs> final : public PostingLogPosBase {
 public:
  static constexpr TokenLayout kLayout = TokenLayout::TermsPosOffs;

  explicit PostingLog(duckdb::ArenaAllocator& blocks)
    : PostingLogPosBase{blocks}, _offs_delta{blocks}, _offs_len{blocks} {}

  size_t BookkeepingMemory() const noexcept {
    return PostingLogPosBase::BookkeepingMemory() + _offs_delta.Memory() +
           _offs_len.Memory() +
           (_entry_offs_start.capacity() + _entry_offs_end.capacity()) *
             sizeof(uint32_t);
  }

  std::span<const uint32_t> EntryOffsStart() const noexcept {
    return {_entry_offs_start.data(), _entry_offs_start.size()};
  }
  std::span<const uint32_t> EntryOffsEnd() const noexcept {
    return {_entry_offs_end.data(), _entry_offs_end.size()};
  }

  void AppendEntry(uint32_t e, const uint32_t* ids, uint32_t n,
                   const uint32_t* pos, uint32_t dense_from,
                   const uint32_t* offs_start, const uint32_t* offs_end) {
    _entry_offs_start.insert(_entry_offs_start.end(), offs_start,
                             offs_start + n);
    _entry_offs_end.insert(_entry_offs_end.end(), offs_end, offs_end + n);
    PostingLogPosBase::AppendEntry(e, ids, n, pos, dense_from);
  }

  void PushBatch(doc_id_t doc, std::span<const uint32_t> term_ids, bool dense,
                 std::span<const uint32_t> pos, uint32_t pos_base,
                 std::span<const uint32_t> offs_start,
                 std::span<const uint32_t> offs_end, uint32_t offs_base) {
    PostingLogPosBase::PushBatch(doc, term_ids, dense, pos, pos_base);
    const auto n = term_ids.size();
    SDB_ASSERT(offs_start.size() == n);
    SDB_ASSERT(offs_end.size() == n);
    OpenOffsDoc(doc);
    _offs_prev =
      _offs_delta.PushNDelta(offs_start.data(), n, offs_base, _offs_prev);
    _offs_len.PushNSub(offs_end.data(), offs_start.data(), n);
  }

  IRS_FORCE_INLINE void PushOne(doc_id_t doc, uint32_t term_id, uint32_t pos,
                                uint32_t offs_start, uint32_t offs_end) {
    SDB_ASSERT(offs_end >= offs_start);
    PostingLogPosBase::PushOne(doc, term_id, pos);
    OpenOffsDoc(doc);
    _offs_delta.Push(offs_start - _offs_prev);
    _offs_prev = offs_start;
    _offs_len.Push(offs_end - offs_start);
  }

  const LogColumn& OffsDelta() const noexcept { return _offs_delta; }
  const LogColumn& OffsLen() const noexcept { return _offs_len; }

 private:
  void OpenOffsDoc(doc_id_t doc) noexcept {
    if (doc != _offs_doc) {
      _offs_prev = 0;
      _offs_doc = doc;
    }
  }

  LogColumn _offs_delta;
  LogColumn _offs_len;
  TrackedVector<uint32_t> _entry_offs_start;
  TrackedVector<uint32_t> _entry_offs_end;
  doc_id_t _offs_doc{doc_limits::kInvalid};
  uint32_t _offs_prev = 0;
};

using PostingLogVariant = std::variant<PostingLog<TokenLayout::Terms>,
                                       PostingLog<TokenLayout::TermsPos>,
                                       PostingLog<TokenLayout::TermsPosOffs>>;

static_assert(static_cast<size_t>(TokenLayout::Terms) == 0 &&
              static_cast<size_t>(TokenLayout::TermsPos) == 1 &&
              static_cast<size_t>(TokenLayout::TermsPosOffs) == 2);

inline PostingLogVariant MakePostingLog(duckdb::ArenaAllocator& blocks,
                                        TokenLayout layout) {
  return Resolve(layout, [&]<TokenLayout L> {
    return PostingLogVariant{std::in_place_type<PostingLog<L>>, blocks};
  });
}

}  // namespace irs
