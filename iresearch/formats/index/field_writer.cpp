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

#include "iresearch/formats/index/field_writer.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cstring>
#include <iresearch/common/fault_points.hpp>
#include <iresearch/storage/external_file_cache/input_file_reader.hpp>
#include <span>
#include <utility>

#include "iresearch/formats/index/index_writer.hpp"
#include "iresearch/formats/posting/block_index.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs::term_dict {

bool FieldWriter::OwnsBlock() const noexcept {
  return _first_block != kNoBlock &&
         (_first_block != _blocks || _first_entry == 0);
}

void FieldWriter::prepare(const FlushState& state, uint64_t keyed_dicts) {
  SDB_ASSERT(state.index);
  _clusters.assign(state.clusters.begin(), state.clusters.end());
  absl::c_sort(_clusters,
               [](const BasicTermReader* lhs, const BasicTermReader* rhs) {
                 return lhs->id() < rhs->id();
               });
  _next_cluster = 0;
  keyed_dicts += _clusters.size();
  if (keyed_dicts > OrdinalLimit(kMaxOrdinalBytes)) [[unlikely]] {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                    ERR_MSG("term dictionary: ", keyed_dicts,
                            " keyed dictionaries exceed the limit of ",
                            OrdinalLimit(kMaxOrdinalBytes)));
  }
  Reset();
  _idx = state.index;
  _docs = state.doc_count;
  _ordinal_bytes = OrdinalBytes(keyed_dicts);
  _out = nullptr;
  auto features = state;
  for (const auto* cluster : _clusters) {
    features.index_features |= cluster->properties().index_features;
  }
  _pw.Prepare(features);
}

void FieldWriter::QueueClustersBefore(field_id id, DictMember member) {
  for (; _next_cluster != _clusters.size(); ++_next_cluster) {
    const auto cluster = _clusters[_next_cluster]->id();
    if (cluster > id || (cluster == id && member == DictMember::Strings)) {
      return;
    }
    _queue.push_back(
      {.dict = StringLayout::kStrings, .reader = _clusters[_next_cluster]});
  }
}

void FieldWriter::Start(DictRef dict, const BasicTermReader& reader) {
  SDB_ASSERT(_phase == Phase::Idle && !_ending);
  const auto id = reader.id();
  QueueClustersBefore(id, dict.member);
  if (_next_cluster != _clusters.size() &&
      _clusters[_next_cluster]->id() == id && dict == StringLayout::kStrings) {
    _queue.push_back({.dict = dict, .reader = _clusters[_next_cluster++]});
    return;
  }
  _queue.push_back({.dict = dict, .reader = &reader});
}

void FieldWriter::StartSlot(field_id id, DictRef dict, TermPostings& docs) {
  SDB_ASSERT(_phase == Phase::Idle && !_ending);
  QueueClustersBefore(id, dict.member);
  _queue.push_back({.job = Job::Slot, .dict = dict, .slot = &docs, .id = id});
}

void FieldWriter::StartSplit(DictRef dict, const BasicTermReader& reader,
                             const DictFsst& fsst, const SplitDocs& docs) {
  SDB_ASSERT(_phase == Phase::Idle && !_ending);
  SDB_ASSERT(IsTermMember(dict.member));
  QueueClustersBefore(reader.id(), dict.member);
  SDB_ASSERT(_next_cluster == _clusters.size() ||
             _clusters[_next_cluster]->id() != reader.id() ||
             dict != StringLayout::kStrings);
  _queue.push_back({.job = Job::Split,
                    .dict = dict,
                    .reader = &reader,
                    .fsst = &fsst,
                    .docs = &docs});
}

void FieldWriter::StartAppend(DictPart& part) {
  SDB_ASSERT(_phase == Phase::Idle && !_ending);
  _queue.push_back({.job = Job::Append, .part = &part});
}

void FieldWriter::StartEndSplit() {
  SDB_ASSERT(_phase == Phase::Idle && !_ending);
  _queue.push_back({.job = Job::EndSplit});
}

void FieldWriter::StartEnd() {
  SDB_ASSERT(_phase == Phase::Idle && !_ending);
  for (; _next_cluster != _clusters.size(); ++_next_cluster) {
    _queue.push_back(
      {.dict = StringLayout::kStrings, .reader = _clusters[_next_cluster]});
  }
  _ending = true;
}

bool FieldWriter::Step(uint64_t budget) {
  for (;;) {
    switch (_phase) {
      case Phase::Idle:
        if (_queued != _queue.size()) {
          BeginQueued(_queue[_queued++]);
          continue;
        }
        _queue.clear();
        _queued = 0;
        if (!_ending) {
          return false;
        }
        BeginIndexes();
        continue;
      case Phase::Terms:
        if (!StepTerms(budget)) {
          return true;
        }
        continue;
      case Phase::Levels:
        if (!StepLevels(budget)) {
          return true;
        }
        continue;
      case Phase::Slot:
        if (!StepSlot(budget)) {
          return true;
        }
        continue;
      case Phase::Append:
        if (!StepAppend(budget)) {
          return true;
        }
        continue;
      case Phase::SplitEnd:
        if (!StepSplitEnd(budget)) {
          return true;
        }
        continue;
      case Phase::Sections:
        if (!StepSections(budget)) {
          return true;
        }
        continue;
      case Phase::Indexes:
        if (!StepIndexes(budget)) {
          return true;
        }
        EndIndexes();
        return false;
    }
  }
}

void FieldWriter::BeginQueued(const Queued& queued) {
  switch (queued.job) {
    case Job::Terms:
      BeginTerms(queued.dict, *queued.reader);
      return;
    case Job::Slot:
      BeginSlot(queued.id, queued.dict);
      _slot = {.docs = queued.slot, .id = queued.id};
      _pw.OpenTerm(_slot.record);
      _phase = Phase::Slot;
      return;
    case Job::Split:
      BeginSplit(queued.dict, *queued.reader, *queued.fsst, *queued.docs);
      return;
    case Job::Append:
      BeginAppend(*queued.part);
      return;
    case Job::EndSplit:
      _split.word = 0;
      _split.doc_count = 0;
      _phase = Phase::SplitEnd;
      return;
  }
  SDB_UNREACHABLE();
}

bool FieldWriter::StepSplitEnd(uint64_t& budget) {
  if (!_split.docs->Count(_split.word, _split.doc_count, budget)) {
    return false;
  }
  EndSplit();
  return true;
}

void FieldWriter::BeginSplit(DictRef dict, const BasicTermReader& reader,
                             const DictFsst& fsst, const SplitDocs& docs) {
  const auto props = reader.properties();
  BeginDict(dict, reader, props, docs.PrecomputedDocsCount());
  _pw.SealGroups();
  Cut();
  _key_prefix.clear();
  if (BuildsRanges(props.index_features, _width)) {
    _ranges.Begin(_pw, _docs);
    _assembler.encoder.StartField(reader, _width);
  }
  _split = {.fsst = &fsst, .docs = &docs, .props = props, .id = reader.id()};
}

void FieldWriter::BeginAppend(DictPart& part) {
  if (part.Sizes().doc != 0) {
    auto& doc = _pw.Output(kDocFile);
    for (auto pad = BlockIndex::Pad(_pw.Bases().doc); pad != 0; --pad) {
      doc.Write<byte_type>(0);
    }
  }
  const auto bases = _pw.Bases();
  _split.part = &part;
  _split.shift = {
    .doc = bases.doc - kPartBase,
    .pos = bases.pos - kPartBase,
    .pay = bases.pay - kPartBase,
  };
  _split.stream = 0;
  _split.copied = 0;
  _split.block = 0;
  _phase = Phase::Append;
}

bool FieldWriter::StepAppend(uint64_t& budget) {
  constexpr uint64_t kCopyUnitBytes = 16;
  constexpr uint64_t kCopyChunk = 64 << 10;
  constexpr uint8_t kStreams[]{kDocFile, kPosFile, kPayFile};
  auto& part = *_split.part;
  const uint64_t sizes[]{part.Sizes().doc, part.Sizes().pos, part.Sizes().pay};
  const duckdb::InputFile* files[]{
    part.Inputs().doc.get(), part.Inputs().pos.get(), part.Inputs().pay.get()};
  while (_split.stream != std::size(kStreams)) {
    const auto size = sizes[_split.stream];
    if (_split.copied == size) {
      ++_split.stream;
      _split.copied = 0;
      continue;
    }
    if (budget == 0) {
      return false;
    }
    SDB_ASSERT(files[_split.stream]);
    duckdb::InputFileReader in{*files[_split.stream]};
    in.Seek(_split.copied);
    auto& out = _pw.Output(kStreams[_split.stream]);
    while (budget != 0 && _split.copied != size) {
      const uint64_t room = budget < kCopyChunk / kCopyUnitBytes
                              ? budget * kCopyUnitBytes
                              : kCopyChunk;
      const uint64_t take = std::min(room, size - _split.copied);
      _split.copy.resize(take);
      in.ReadData(_split.copy.data(), take);
      out.WriteData(_split.copy.data(), take);
      _split.copied += take;
      budget -= std::min(budget, (take + kCopyUnitBytes - 1) / kCopyUnitBytes);
    }
  }
  const auto& totals = part.Stats();
  const auto& terms = part.Terms();
  auto& blocks = part.Blocks();
  if (_key_prefix.empty() && _terms.count + terms.count > 1) {
    AssignOrdinal();
    SDB_ASSERT(_split.pending.size() <= 1);
    for (auto& pending : _split.pending) {
      WriteSplitBlock(pending);
    }
    _split.pending.clear();
  }
  while (_split.block != blocks.size()) {
    if (budget == 0) {
      return false;
    }
    auto& block = blocks[_split.block++];
    block.records.Rebase(_split.shift);
    budget -= std::min<uint64_t>(budget, block.keys.ends.size());
    if (_key_prefix.empty()) {
      _split.pending.push_back(std::move(block));
      continue;
    }
    WriteSplitBlock(block);
  }
  if (terms.count != 0 && _terms.count == 0) {
    _terms.min.assign(terms.min);
    _terms.single = terms.single;
    _terms.single.meta.doc_start += _split.shift.doc + kPartBase;
    _terms.single.pos.pos_start += _split.shift.pos + kPartBase;
    _terms.single.pos.pay_start += _split.shift.pay + kPartBase;
  }
  _terms.count += terms.count;
  if (_ranges.Active()) {
    _ranges.Append(part.Ranges(), _split.shift.doc + kPartBase);
  }
  _split.total_freq += totals.total_freq;
  _split.docs_sum += totals.docs_sum;
  _split.fsst_used |= totals.fsst_used;
  _split.part = nullptr;
  _phase = Phase::Idle;
  return true;
}

void FieldWriter::WriteSplitBlock(DictPart::Block& block) {
  auto& built = block.keys;
  SDB_ASSERT(!built.ends.empty());
  SDB_ASSERT(
    _key_prefix.size() <=
    (built.kind == BlockKind::FixedStride ? built.prefix : built.head_skip));
  const auto last = static_cast<uint32_t>(built.ends.size() - 1);
  const auto set_ordinal = [&](uint32_t i) {
    const uint32_t begin = i == 0 ? 0 : built.ends[i - 1];
    absl::c_copy(_key_prefix, built.keys.begin() + begin);
  };
  set_ordinal(0);
  set_ordinal(last);
  if (_first_block == kNoBlock) {
    _first_block = _blocks;
    _first_entry = 0;
    _first_record = 0;
  }
  FeedIndex(built);
  WriteBlock(built, block.records,
             block.size - block.records_bytes + block.records.Bytes());
  _split.last_entry = last;
}

void FieldWriter::EndSplit() {
  if (_ranges.Active()) {
    _ranges.Finish(_terms.count);
  }
  const auto stats = _pw.EndField();
  if (_terms.count != 0) {
    auto& head = AddHead(_split.id, _split.props,
                         {
                           .docs = _split.doc_count,
                           .docs_sum = _split.docs_sum,
                           .total_freq = _split.total_freq,
                           .has_score_bounds = stats.has_score_bounds,
                         });
    if (_terms.count != 1) {
      SDB_ASSERT(_split.pending.empty() && !_key_prefix.empty());
      if (_split.fsst_used) {
        head.fsst_table = _split.fsst->table;
      }
      SetBounds(head, _last, _blocks - 1, _split.last_entry);
    }
  }
  _split = {};
  EndRangedDict();
}

bool FieldWriter::StepSlot(uint64_t& budget) {
  if (!_pw.WriteDocs(*_slot.docs, _slot.record, {}, budget)) {
    return false;
  }
  _pw.CloseTerm(_slot.record);
  EndSlot(_slot.id, _slot.record);
  _slot = {};
  _phase = Phase::Idle;
  return true;
}

duckdb::WriteStream& FieldWriter::Out() {
  if (!_out) {
    _out = &_idx->BlocksOut();
  }
  return *_out;
}

void FieldWriter::Begin(field_id id, DictRef dict) noexcept {
  SDB_ASSERT(Contains(dict));
  SDB_ASSERT(!field_limits::valid(_last_id) || _last_id < id ||
             (_last_id == id && _dict.layout == dict.layout &&
              _dict.member < dict.member));
  _last_id = id;
  _dict = dict;
}

void FieldWriter::WriteSlot(field_id id, DictRef dict,
                            std::span<const doc_id_t> docs) {
  SDB_ASSERT(_phase == Phase::Idle && !_ending);
  QueueClustersBefore(id, dict.member);
  Drain();
  BeginSlot(id, dict);
  PostingRecord record;
  _pw.WritePostings(
    PostingRows{.span = {.docs = docs.data(), .count = docs.size()}}, record);
  EndSlot(id, record);
}

void FieldWriter::BeginSlot(field_id id, DictRef dict) {
  SDB_ASSERT(!IsTermMember(dict.member));
  Begin(id, dict);
  BeginPostings(_pw, {}, nullptr, 0);
}

void FieldWriter::EndSlot(field_id id, const PostingRecord& posting) {
  [[maybe_unused]] const auto stats = _pw.EndField();
  SDB_ASSERT(!stats.has_score_bounds);
  if (posting.meta.docs_count == 0) {
    return;
  }
  auto& head = _heads.emplace_back(FieldHead{
    .id = id,
    .layout = _dict.layout,
    .member = _dict.member,
    .term_count = 1,
    .doc_count = posting.meta.docs_count,
  });
  RecordOutput record{head.record};
  _pw.Encode(record, posting, false);
  head.record.size = record.Size();
}

void FieldWriter::BeginDict(DictRef dict, const BasicTermReader& reader,
                            const FieldProperties& props,
                            uint64_t precomputed_docs_count) {
  SDB_ASSERT(IsTermMember(dict.member));
  SDB_ASSERT(_terms.count == 0 && _first_block == kNoBlock);
  Begin(reader.id(), dict);
  BeginPostings(_pw, props, reader.PayloadWriter(), precomputed_docs_count);
  _width = reader.key_width <= kMaxStride ? reader.key_width : 0;
  _index.Reset(GatesTerms(_dict.member, _width));
}

void FieldWriter::EndDict() {
  ResetField();
  _phase = _index_pending ? Phase::Sections : Phase::Idle;
}

void FieldWriter::BeginTerms(DictRef dict, const BasicTermReader& reader) {
  const auto props = reader.properties();
  BeginDict(dict, reader, props, reader.PrecomputedDocsCount());
  if (BuildsRanges(props.index_features, _width)) {
    SDB_ASSERT(!IsSubsetOf(IndexFeatures::Pos, props.index_features));
    _ranges.Begin(_pw, _docs);
  }
  _job = {
    .reader = &reader,
    .props = props,
    .cursor = StartTerms(_assembler, _pw, reader, props, _width, nullptr,
                         _ranges.Tee()),
  };
  _phase = Phase::Terms;
}

void FieldWriter::AddTerm(bytes_view term, const PostingRecord& record) {
  Add(term, record);
  if (_ranges.Active()) {
    _ranges.Add(term, record.meta);
  }
}

bool FieldWriter::StepTerms(uint64_t& budget) {
  auto& cursor = _job.cursor;
  const auto add = [&](bytes_view term, const PostingRecord& record) {
    AddTerm(term, record);
  };
  if (_compaction) {
    if (!cursor.Step(_pw, budget, add)) {
      return false;
    }
    EndTerms();
    return true;
  }
  constexpr size_t kTermBatch = 128;
  bytes_view term_batch[kTermBatch];
  PostingRows posting_batch[kTermBatch];
  while (const size_t n = cursor.terms->NextTermsWithPostings(
           term_batch, posting_batch, cursor.features)) {
    for (size_t i = 0; i != n; ++i) {
      PostingRecord record;
      _pw.WritePostings(posting_batch[i], record, cursor.tee);
      cursor.Consume(term_batch[i], record, add);
    }
  }
  EndTerms();
  return true;
}

void FieldWriter::EndTerms() {
  EndField(_job.reader->id(), _job.props, _job.cursor.total_freq,
           _job.cursor.docs_sum);
  _job = {};
  if (_assembler.encoder.Coded()) {
    Cut();
  }
  _assembler.records.Close();
  EndRangedDict();
}

void FieldWriter::EndRangedDict() {
  if (_ranges.Active() && _ranges.Height() != 0) {
    auto& head = _heads.back();
    SDB_ASSERT(head.term_count > 1 && head.levels.empty());
    SDB_ASSERT(!_index_pending);
    head.levels.reserve(_ranges.Height());
    _levels = {};
    BeginLevel();
    _phase = Phase::Levels;
    return;
  }
  EndDict();
}

bool FieldWriter::StepSections(uint64_t& budget) {
  if (budget == 0) {
    return false;
  }
  --budget;
  _sections.push_back(_index.Finish());
  _index_pending = false;
  _phase = Phase::Idle;
  return true;
}

void FieldWriter::BeginLevel() {
  ClearTerms(_terms);
  _first_block = kNoBlock;
  _index.Reset(GatesTerms(_dict.member, _width));
  const auto& head = _heads.back();
  _assembler.records.Start(head.features, head.text.has_score_bounds);
}

bool FieldWriter::StepLevels(uint64_t& budget) {
  while (budget != 0) {
    const uint32_t count = _ranges.Count(_levels.level);
    if (_levels.entry != count) {
      const auto entry = _ranges.At(_levels.level, _levels.entry++);
      Add(entry.key, PostingRecord{.meta = entry.meta});
      --budget;
      continue;
    }
    SDB_ASSERT(_terms.count == count && count > 1);
    auto& head = _heads.back();
    auto& dict = head.levels.emplace_back();
    dict.id = head.id;
    dict.layout = head.layout;
    dict.member = head.member;
    dict.features = head.features;
    dict.term_count = count;
    dict.doc_count = head.doc_count;
    dict.width = head.width;
    dict.min = _terms.min;
    EndKeyed(dict);
    _assembler.records.Close();
    if (++_levels.level == _ranges.Height()) {
      _levels = {};
      EndDict();
      return true;
    }
    _levels.entry = 0;
    BeginLevel();
  }
  return false;
}

void FieldWriter::Add(bytes_view term, const PostingRecord& record) {
  if (CountTerm(_terms, term, record)) {
    return;
  }
  if (_terms.count == 2) {
    AssignOrdinal();
    Commit(_terms.min, _terms.single);
  }
  Commit(term, record);
}

void FieldWriter::AssignOrdinal() {
  SDB_ENSURE(_ordinal < OrdinalLimit(_ordinal_bytes),
             "term dictionary: more keyed dictionaries than ",
             OrdinalLimit(_ordinal_bytes));
  _key_prefix.clear();
  AppendOrdinal(_key_prefix, _ordinal++, _ordinal_bytes);
}

void FieldWriter::Commit(bytes_view term, const PostingRecord& record) {
  AppendOrCut(
    _assembler, _key_prefix, term, record, [&] { return OwnsBlock(); },
    [&] {
      if (_first_block != kNoBlock) {
        FeedIndex(_assembler.encoder.Block());
      }
      Cut();
    });
  if (_first_block == kNoBlock) {
    _first_block = _blocks;
    _first_entry = _assembler.encoder.Count() - 1;
    _first_record = static_cast<uint32_t>(_assembler.records.Bytes());
  }
}

void FieldWriter::FeedIndex(const BlockBuilder& block) {
  const auto prefix = _key_prefix.size();
  const auto first = _first_block == _blocks ? _first_entry : 0;
  _index.Add(static_cast<uint32_t>(block.ends.size()) - first, [&](uint32_t i) {
    return KeyAt(block, first + i).substr(prefix);
  });
}

void FieldWriter::Cut() {
  SealBlock(_assembler,
            [&](const BlockBuilder& block, const BlockRecords& records,
                uint64_t size, uint64_t) { WriteBlock(block, records, size); });
}

void FieldWriter::WriteBlock(const BlockBuilder& block,
                             const BlockRecords& records, uint64_t size) {
  const auto first = KeyAt(block, 0);
  if (_blocks != 0) {
    _separators.arena.append(
      first.substr(0, CommonPrefixLength(bytes_view{_last}, first) + 1));
    _separators.offsets.push_back(
      static_cast<uint32_t>(_separators.arena.size()));
  }
  _last.assign(KeyAt(block, block.ends.size() - 1));
  auto& out = Out();
  const uint64_t position = out.Position();
  const uint64_t pad = (kPage - position % kPage) % kPage;
  for (uint64_t i = 0; i != pad; ++i) {
    out.Write<byte_type>(0);
  }
  if (_blocks == 0) {
    _first_page = (position + pad) / kPage;
  }
  const auto pages = static_cast<uint32_t>((size + kPage - 1) / kPage);
  if (pages != 1) {
    _spans.push_back({.block = _blocks, .extra = pages - 1});
  }
  SerializeBlock(block, records, out);
  SDB_ENSURE(out.Position() == position + pad + size,
             "term dictionary: block of ", out.Position() - position - pad,
             " bytes, sized as ", size);
  ++_blocks;
}

void FieldWriter::EndField(field_id id, const FieldProperties& props,
                           uint64_t total_freq, uint64_t docs_sum) {
  if (_ranges.Active()) {
    _ranges.Finish(_terms.count);
  }
  const auto stats = _pw.EndField();
  if (_terms.count == 0) {
    return;
  }
  auto& head = AddHead(id, props,
                       {
                         .docs = stats.docs_count,
                         .docs_sum = docs_sum,
                         .total_freq = total_freq,
                         .has_score_bounds = stats.has_score_bounds,
                       });
  if (_terms.count == 1) {
    return;
  }
  head.fsst_table = _assembler.encoder.TakeFsstTable();
  EndKeyed(head);
}

FieldHead& FieldWriter::AddHead(field_id id, const FieldProperties& props,
                                const Totals& totals) {
  auto& head = _heads.emplace_back();
  head.id = id;
  head.layout = _dict.layout;
  head.member = _dict.member;
  head.features = props.index_features;
  head.term_count = _terms.count;
  head.doc_count = totals.docs;
  head.single_valued = totals.docs_sum == totals.docs;
  if (_dict.member == DictMember::Strings) {
    head.text.total_freq = totals.total_freq;
    SDB_IF_FAILURE("irs::term_dict::TotalTermFreqPast32Bits") {
      head.text.total_freq += uint64_t{1} << 32;
    }
    head.text.norm = props.norm;
    head.text.has_score_bounds = totals.has_score_bounds;
  }
  head.width = _width;
  head.min = _terms.min;
  if (_terms.count == 1) {
    RecordOutput record{head.record};
    _pw.Encode(record, _terms.single, head.text.has_score_bounds);
    head.record.size = record.Size();
  }
  return head;
}

void FieldWriter::EndKeyed(FieldHead& head) {
  if (_first_block != _blocks) {
    FeedIndex(_assembler.encoder.Block());
  }
  const uint32_t last = _assembler.encoder.Count() - 1;
  SetBounds(head, _assembler.encoder.Key(last), _blocks, last);
}

void FieldWriter::SetBounds(FieldHead& head, bytes_view last_key,
                            uint32_t last_block, uint32_t last_entry) {
  head.max = last_key.substr(_key_prefix.size());
  head.first_block = _first_block;
  head.first_entry = _first_entry;
  head.first_record = _first_record;
  head.last_block = last_block;
  head.last_entry = last_entry;
  _index_pending = _first_block != last_block && _index.Gated();
}

void FieldWriter::ResetField() noexcept {
  _ranges.Clear();
  ClearTerms(_terms);
  _first_block = kNoBlock;
  _assembler.encoder.EndField();
}

void FieldWriter::Reset() noexcept {
  _queue.clear();
  _queued = 0;
  _phase = Phase::Idle;
  _ending = false;
  _index_pending = false;
  _job = {};
  _levels = {};
  _slot = {};
  _split = {};
  _indexes = {};
  ResetField();
  _assembler.encoder.Reset();
  _assembler.records.Clear();
  _spans.clear();
  _heads.clear();
  _last.clear();
  _separators = {};
  _sections.clear();
  _first_page = 0;
  _blocks = 0;
  _ordinal = 0;
  _ordinal_bytes = 1;
  _last_id = field_limits::invalid();
  _dict = {};
}

void FieldWriter::BeginIndexes() {
  _clusters.clear();
  Cut();
  _pw.End();
  _indexes = {};
  if (!_heads.empty()) {
    _indexes.blocks_end = _out ? _out->Position() : 0;
  }
  _phase = Phase::Indexes;
}

bool FieldWriter::StepIndexes(uint64_t& budget) {
  while (_indexes.head != _heads.size()) {
    auto& head = _heads[_indexes.head];
    if (head.term_count == 1) {
      ++_indexes.head;
      continue;
    }
    if (budget == 0) {
      return false;
    }
    auto& dict = _indexes.level == 0 ? head : head.levels[_indexes.level - 1];
    auto& prefix = _indexes.prefix;
    prefix.clear();
    AppendOrdinal(prefix, _indexes.ordinal++, _ordinal_bytes);
    if (const uint32_t blocks = dict.last_block - dict.first_block + 1;
        blocks != 1) {
      DictSections sections;
      if (GatesTerms(dict.member, dict.width)) {
        sections = std::move(_sections[_indexes.gated++]);
      }
      dict.index =
        BuildTrie(dict, prefix, blocks, _separators, std::move(sections));
      budget -= std::min<uint64_t>(budget, blocks);
    }
    if (_indexes.level++ == head.levels.size()) {
      _indexes.level = 0;
      ++_indexes.head;
    }
  }
  return true;
}

void FieldWriter::EndIndexes() {
  if (!_heads.empty()) {
    SDB_ASSERT(_indexes.gated == _sections.size());
    TermsMeta terms{
      .blocks = _blocks,
      .first_page = _first_page,
      .spans = std::move(_spans),
      .blocks_end = _indexes.blocks_end,
      .fields = std::move(_heads),
      .ordinal_bytes = _ordinal_bytes,
    };
    _idx->SetTerms(std::move(terms));
  }
  Reset();
  _idx = nullptr;
  _out = nullptr;
}

}  // namespace irs::term_dict
