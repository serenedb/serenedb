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
#include <duckdb/common/fault_points.hpp>
#include <duckdb/storage/external_file_cache/input_file_reader.hpp>
#include <span>
#include <utility>

#include "iresearch/formats/index/index_writer.hpp"
#include "iresearch/formats/posting/block_index.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/bytes_utils.hpp"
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
      _pw.OpenTerm(_slot.meta);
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
  _phase = Phase::Idle;
  EndSplit();
  return true;
}

void FieldWriter::BeginSplit(DictRef dict, const BasicTermReader& reader,
                             const DictFsst& fsst, const SplitDocs& docs) {
  Begin(reader.id(), dict);
  const auto props = reader.properties();
  _pw.SetTermPayloadWriter(nullptr);
  _pw.BeginField(props);
  _pw.SealGroups();
  Cut();
  _width = reader.key_width <= kMaxStride ? reader.key_width : 0;
  _index.Reset(GatesTerms(_dict.member, _width));
  _first_block = kNoBlock;
  _split = {.fsst = &fsst, .docs = &docs, .props = props, .id = reader.id()};
}

void FieldWriter::BeginAppend(DictPart& part) {
  auto& doc = _pw.Output(kDocFile);
  for (auto pad = BlockIndex::Pad(_pw.Bases().doc); pad != 0; --pad) {
    doc.Write<byte_type>(0);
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
  const uint64_t sizes[]{part.Sizes().doc, part.Sizes().pos,
                         part.Sizes().pay};
  const duckdb::InputFile* files[]{part.Inputs().doc.get(),
                                   part.Inputs().pos.get(),
                                   part.Inputs().pay.get()};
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
      const uint64_t take = std::min(kCopyChunk, size - _split.copied);
      _split.copy.resize(take);
      in.ReadData(_split.copy.data(), take);
      out.WriteData(_split.copy.data(), take);
      _split.copied += take;
      budget -= std::min(budget, (take + kCopyUnitBytes - 1) / kCopyUnitBytes);
    }
  }
  const auto& totals = part.Stats();
  auto& blocks = part.Blocks();
  if (_split.ordinal.empty() && _split.terms + totals.terms > 1) {
    SDB_ENSURE(_ordinal < OrdinalLimit(_ordinal_bytes),
               "term dictionary: more keyed dictionaries than ",
               OrdinalLimit(_ordinal_bytes));
    AppendOrdinal(_split.ordinal, _ordinal++, _ordinal_bytes);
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
    if (_split.ordinal.empty()) {
      _split.pending.push_back(std::move(block));
      continue;
    }
    WriteSplitBlock(block);
  }
  if (totals.terms != 0 && _split.terms == 0) {
    _split.min.assign(part.Min());
    _split.single = part.Single();
    _split.single.doc_start += _split.shift.doc + kPartBase;
    _split.single.pos_start += _split.shift.pos + kPartBase;
    _split.single.pay_start += _split.shift.pay + kPartBase;
  }
  _split.terms += totals.terms;
  _split.total_freq += totals.total_freq;
  _split.docs_sum += totals.docs_sum;
  _split.has_score_bounds = totals.has_score_bounds;
  _split.fsst_used |= totals.fsst_used;
  _split.part = nullptr;
  _phase = Phase::Idle;
  return true;
}

void FieldWriter::WriteSplitBlock(DictPart::Block& block) {
  const auto& ordinal = _split.ordinal;
  const auto count = static_cast<uint32_t>(block.keys.ends.size());
  SDB_ASSERT(count != 0);
  const auto key = [&](uint32_t i) {
    bstring real{ordinal};
    real.append(KeyAt(block.keys, i).substr(ordinal.size()));
    return real;
  };
  const auto first = key(0);
  if (_blocks != 0) {
    const bytes_view first_view{first};
    _separators.arena.append(first_view.substr(
      0, CommonPrefixLength(bytes_view{_last}, first_view) + 1));
    _separators.offsets.push_back(
      static_cast<uint32_t>(_separators.arena.size()));
  }
  _last = key(count - 1);
  if (_first_block == kNoBlock) {
    _first_block = _blocks;
    _first_entry = 0;
    _first_record = 0;
  }
  _index.Add(count, [&](uint32_t i) {
    return KeyAt(block.keys, i).substr(ordinal.size());
  });
  const uint64_t size =
    block.size - block.records_bytes + block.records.Bytes();
  WriteBlock(size, [&](duckdb::WriteStream& out) {
    SerializeBlock(block.keys, block.records, out, ordinal);
  });
  _split.last_entry = count - 1;
}

void FieldWriter::EndSplit() {
  const auto stats = _pw.EndField();
  auto split = std::exchange(_split, {});
  if (split.terms == 0) {
    return;
  }
  auto& head = _heads.emplace_back();
  head.id = split.id;
  head.layout = _dict.layout;
  head.member = _dict.member;
  head.features = split.props.index_features;
  head.term_count = split.terms;
  head.doc_count = split.doc_count;
  head.single_valued = split.docs_sum == split.doc_count;
  if (_dict.member == DictMember::Strings) {
    head.text.total_freq = split.total_freq;
    SDB_IF_FAILURE("irs::term_dict::TotalTermFreqPast32Bits") {
      head.text.total_freq += uint64_t{1} << 32;
    }
    head.text.norm = split.props.norm;
    head.text.has_score_bounds = stats.has_score_bounds;
  }
  head.width = _width;
  head.min = ViewCast<char>(bytes_view{split.min});
  if (split.terms == 1) {
    RecordOutput record;
    _pw.Encode(record, split.single);
    head.record = ViewCast<char>(record.View());
    return;
  }
  SDB_ASSERT(split.pending.empty() && !split.ordinal.empty());
  if (split.fsst_used) {
    head.fsst_table = split.fsst->table;
  }
  head.max = ViewCast<char>(bytes_view{_last}.substr(split.ordinal.size()));
  head.first_block = _first_block;
  head.first_entry = _first_entry;
  head.first_record = _first_record;
  head.last_block = _blocks - 1;
  head.last_entry = split.last_entry;
  _first_block = kNoBlock;
  if (head.first_block != head.last_block && _index.Gated()) {
    _index_pending = true;
    _phase = Phase::Sections;
  }
}

bool FieldWriter::StepSlot(uint64_t& budget) {
  if (!_pw.WriteDocs(*_slot.docs, _slot.meta, {}, budget)) {
    return false;
  }
  _pw.CloseTerm(_slot.meta);
  EndSlot(_slot.id, _slot.meta);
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
  PostingMeta meta;
  _pw.WritePostings(
    PostingRows{.span = {.docs = docs.data(), .count = docs.size()}}, meta);
  EndSlot(id, meta);
}

void FieldWriter::BeginSlot(field_id id, DictRef dict) {
  SDB_ASSERT(!IsTermMember(dict.member));
  Begin(id, dict);
  _pw.SetTermPayloadWriter(nullptr);
  _pw.BeginField({});
}

void FieldWriter::EndSlot(field_id id, const PostingMeta& meta) {
  _pw.EndField();
  if (meta.docs_count == 0) {
    return;
  }
  RecordOutput record;
  _pw.Encode(record, meta);
  _heads.push_back({
    .id = id,
    .layout = _dict.layout,
    .member = _dict.member,
    .term_count = 1,
    .doc_count = meta.docs_count,
    .record = std::string{ViewCast<char>(record.View())},
  });
}

void FieldWriter::BeginTerms(DictRef dict, const BasicTermReader& reader) {
  const auto id = reader.id();
  SDB_ASSERT(IsTermMember(dict.member));
  Begin(id, dict);
  const auto props = reader.properties();
  _pw.SetTermPayloadWriter(reader.PayloadWriter());
  _pw.BeginField(props);
  _assembler.StartRun(props.index_features);
  _width = reader.key_width <= kMaxStride ? reader.key_width : 0;
  _assembler.StartField(reader, _width);
  _index.Reset(GatesTerms(_dict.member, _width));
  if (IsSubsetOf(IndexFeatures::Ranges, props.index_features) && _width != 0) {
    SDB_ASSERT(!IsSubsetOf(IndexFeatures::Pos, props.index_features));
    _ranges.Begin(_pw, _docs);
  }
  _job = {
    .reader = &reader,
    .props = props,
    .cursor = {.terms = reader.iterator(),
               .tee = _ranges.Tee(),
               .features = props.index_features},
  };
  SDB_ASSERT(_job.cursor.terms);
  _phase = Phase::Terms;
}

void FieldWriter::AddTerm(bytes_view term, const PostingMeta& meta) {
  Add(term, meta);
  if (_ranges.Active()) {
    _ranges.Add(term, meta);
  }
}

bool FieldWriter::StepTerms(uint64_t& budget) {
  auto& cursor = _job.cursor;
  const auto add = [&](bytes_view term, const PostingMeta& meta) {
    AddTerm(term, meta);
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
  while (budget != 0) {
    const size_t n = cursor.terms->NextTermsWithPostings(
      term_batch, posting_batch, cursor.features);
    if (n == 0) {
      EndTerms();
      return true;
    }
    for (size_t i = 0; i != n; ++i) {
      PostingMeta meta;
      _pw.WritePostings(posting_batch[i], meta, cursor.tee);
      budget -= std::min<uint64_t>(budget, uint64_t{meta.docs_count} + 1);
      cursor.Consume(term_batch[i], meta, add);
    }
  }
  return false;
}

void FieldWriter::EndTerms() {
  EndField(_job.reader->id(), _job.props, _job.cursor.total_freq,
           _job.cursor.docs_sum);
  _job = {};
  if (_assembler.Coded()) {
    Cut();
  }
  _assembler.CloseRun();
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
  ResetField();
  _phase = _index_pending ? Phase::Sections : Phase::Idle;
}

bool FieldWriter::StepSections(uint64_t& budget) {
  if (!_index.FinishStep(budget)) {
    return false;
  }
  _sections.push_back(_index.TakeSections());
  _index_pending = false;
  _phase = Phase::Idle;
  return true;
}

void FieldWriter::BeginLevel() {
  _min.clear();
  _terms = 0;
  _first_block = kNoBlock;
  _index.Reset(GatesTerms(_dict.member, _width));
  _assembler.StartRun(_heads.back().features);
}

bool FieldWriter::StepLevels(uint64_t& budget) {
  while (budget != 0) {
    const uint32_t count = _ranges.Count(_levels.level);
    if (_levels.entry != count) {
      const auto entry = _ranges.At(_levels.level, _levels.entry++);
      Add(entry.key, entry.meta);
      --budget;
      continue;
    }
    SDB_ASSERT(_terms == count && count > 1);
    auto& head = _heads.back();
    auto& dict = head.levels.emplace_back();
    dict.id = head.id;
    dict.layout = head.layout;
    dict.member = head.member;
    dict.features = head.features;
    dict.term_count = count;
    dict.doc_count = head.doc_count;
    dict.width = head.width;
    dict.min = ViewCast<char>(bytes_view{_min});
    EndKeyed(dict);
    _assembler.CloseRun();
    if (++_levels.level == _ranges.Height()) {
      _levels = {};
      ResetField();
      _phase = Phase::Idle;
      return true;
    }
    _levels.entry = 0;
    BeginLevel();
  }
  return false;
}

void FieldWriter::Add(bytes_view term, const PostingMeta& meta) {
  if (_terms++ == 0) {
    _min.assign(term);
    _single = meta;
    return;
  }
  if (_terms == 2) {
    SDB_ENSURE(_ordinal < OrdinalLimit(_ordinal_bytes),
               "term dictionary: more keyed dictionaries than ",
               OrdinalLimit(_ordinal_bytes));
    _key_prefix.clear();
    AppendOrdinal(_key_prefix, _ordinal++, _ordinal_bytes);
    Commit(_min, _single);
  }
  Commit(term, meta);
}

void FieldWriter::Commit(bytes_view term, const PostingMeta& meta) {
  if (!Append(term, meta)) {
    if (_first_block != kNoBlock) {
      FeedIndex();
    }
    Cut();
    Append(term, meta);
  }
  if (_first_block == kNoBlock) {
    _first_block = _blocks;
    _first_entry = _assembler.Count() - 1;
    _first_record = static_cast<uint32_t>(_assembler.RecordBytes());
  }
}

bool FieldWriter::Append(bytes_view term, const PostingMeta& meta) {
  return _assembler.Append(_key_prefix, term, meta, OwnsBlock());
}

void FieldWriter::FeedIndex() {
  const auto prefix = _key_prefix.size();
  const auto first = _first_block == _blocks ? _first_entry : 0;
  _index.Add(_assembler.Count() - first, [&](uint32_t i) {
    return _assembler.Key(first + i).substr(prefix);
  });
}

void FieldWriter::Cut() {
  if (_assembler.Empty()) {
    return;
  }
  const auto first = _assembler.Key(0);
  if (_blocks != 0) {
    _separators.arena.append(
      first.substr(0, CommonPrefixLength(bytes_view{_last}, first) + 1));
    _separators.offsets.push_back(
      static_cast<uint32_t>(_separators.arena.size()));
  }
  _last.assign(_assembler.Key(_assembler.Count() - 1));
  _assembler.Seal([&](BlockBuilder& block, BlockRecords& records,
                      uint64_t size, uint64_t) {
    WriteBlock(size, [&](duckdb::WriteStream& out) {
      SerializeBlock(block, records, out, {});
    });
  });
}

void FieldWriter::WriteBlock(
  uint64_t size, absl::FunctionRef<void(duckdb::WriteStream&)> serialize) {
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
  serialize(out);
  SDB_ENSURE(out.Position() == position + pad + size,
             "term dictionary: block of ", out.Position() - position - pad,
             " bytes, sized as ", size);
  ++_blocks;
}

void FieldWriter::EndField(field_id id, const FieldProperties& props,
                           uint64_t total_freq, uint64_t docs_sum) {
  if (_ranges.Active()) {
    _ranges.Finish(_terms);
  }
  const auto stats = _pw.EndField();
  if (_terms == 0) {
    return;
  }

  auto& head = _heads.emplace_back();
  head.id = id;
  head.layout = _dict.layout;
  head.member = _dict.member;
  head.features = props.index_features;
  head.term_count = _terms;
  head.doc_count = stats.docs_count;
  head.single_valued = docs_sum == stats.docs_count;
  const bool text = _dict.member == DictMember::Strings;
  if (text) {
    head.text.total_freq = total_freq;
    SDB_IF_FAILURE("irs::term_dict::TotalTermFreqPast32Bits") {
      head.text.total_freq += uint64_t{1} << 32;
    }
    head.text.norm = props.norm;
    head.text.has_score_bounds = stats.has_score_bounds;
  }
  head.width = _width;
  head.min = ViewCast<char>(bytes_view{_min});
  if (_terms == 1) {
    RecordOutput record;
    _pw.Encode(record, _single);
    head.record = ViewCast<char>(record.View());
    return;
  }
  head.fsst_table = _assembler.TakeFsstTable();
  EndKeyed(head);
}

void FieldWriter::EndKeyed(FieldHead& head) {
  const uint32_t last = _assembler.Count() - 1;
  head.max = ViewCast<char>(_assembler.Key(last).substr(_key_prefix.size()));
  head.first_block = _first_block;
  head.first_entry = _first_entry;
  head.first_record = _first_record;
  head.last_block = _blocks;
  head.last_entry = last;
  if (_first_block != _blocks) {
    FeedIndex();
    _index_pending = _index.Gated();
  }
}

void FieldWriter::ResetField() noexcept {
  _ranges.Clear();
  _min.clear();
  _terms = 0;
  _first_block = kNoBlock;
  _assembler.EndField();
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
  _assembler.Clear();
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
    auto& out = Out();
    _indexes.blocks_end = out.Position();
    WriteArray(out, _separators.offsets);
    WriteArray(out, _separators.arena);
    _indexes.separators_size = out.Position() - _indexes.blocks_end;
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
    auto& dict = _indexes.level == 0 ? head : head.levels[_indexes.level - 1];
    if (!_indexes.job) {
      if (budget == 0) {
        return false;
      }
      auto& prefix = _indexes.prefix;
      prefix.clear();
      AppendOrdinal(prefix, _indexes.ordinal++, _ordinal_bytes);
      const uint32_t blocks = dict.last_block - dict.first_block + 1;
      if (blocks != 1) {
        DictSections sections;
        if (GatesTerms(dict.member, dict.width)) {
          sections = std::move(_sections[_indexes.gated++]);
        }
        _indexes.at = Out().Position();
        _indexes.job = std::make_unique<DictIndexJob>(
          dict, prefix, blocks, _separators, std::move(sections));
      }
    }
    if (_indexes.job) {
      auto& out = Out();
      if (!_indexes.job->Step(out, budget)) {
        return false;
      }
      dict.index.size = out.Position() - _indexes.at;
      _indexes.job.reset();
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
    auto& out = Out();
    TermsMeta terms{
      .blocks = _blocks,
      .first_page = _first_page,
      .spans = std::move(_spans),
      .blocks_end = _indexes.blocks_end,
      .fields = std::move(_heads),
      .separators = {.size = _indexes.separators_size},
      .ordinal_bytes = _ordinal_bytes,
    };
    [[maybe_unused]] const bool placed = PlaceSections(terms, out.Position());
    SDB_ASSERT(placed);
    _idx->SetTerms(std::move(terms));
  }
  Reset();
  _idx = nullptr;
  _out = nullptr;
}

}  // namespace irs::term_dict
