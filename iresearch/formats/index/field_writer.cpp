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
#include <span>

#include "iresearch/formats/index/index_writer.hpp"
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
  _queue.push_back({.dict = dict, .slot = &docs, .id = id});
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
  if (queued.slot) {
    BeginSlot(queued.id, queued.dict);
    _slot = {.docs = queued.slot, .id = queued.id};
    _pw.OpenTerm(_slot.meta);
    _phase = Phase::Slot;
    return;
  }
  BeginTerms(queued.dict, *queued.reader);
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
  _records.Start(props.index_features);
  _width = reader.key_width <= kMaxStride ? reader.key_width : 0;
  _encoder.StartField(reader, _width);
  _index.Reset(GatesTerms(_dict.member, _width));
  if (IsSubsetOf(IndexFeatures::Ranges, props.index_features) && _width != 0) {
    SDB_ASSERT(!IsSubsetOf(IndexFeatures::Pos, props.index_features));
    _ranges.Begin(_pw, _docs);
  }
  _job = {
    .reader = &reader,
    .props = props,
    .terms = reader.iterator(),
    .tee = _ranges.Tee(),
    .freq_exists =
      IndexFeatures::None != (props.index_features & IndexFeatures::Freq),
  };
  SDB_ASSERT(_job.terms);
  _phase = Phase::Terms;
}

void FieldWriter::Consume(bytes_view term, const PostingMeta& meta) {
  if (_job.freq_exists) {
    _job.total_freq += meta.freq;
  }
  if (meta.docs_count == 0) {
    return;
  }
  _job.docs_sum += meta.docs_count;
  if (!_job.freq_exists) {
    _job.total_freq += meta.docs_count;
  }
  Add(term, meta);
  if (_ranges.Active()) {
    _ranges.Add(term, meta);
  }
}

bool FieldWriter::StepTerms(uint64_t& budget) {
  auto& terms = *_job.terms;
  const auto features = _job.props.index_features;
  if (_compaction) {
    while (budget != 0) {
      if (!_job.postings) {
        if (!terms.next()) {
          EndTerms();
          return true;
        }
        --budget;
        _job.meta = {};
        _job.postings = terms.postings(features);
        _pw.OpenTerm(_job.meta);
      }
      if (!_pw.WriteDocs(*_job.postings, _job.meta, _job.tee, budget)) {
        return false;
      }
      _pw.CloseTerm(_job.meta);
      _job.postings.reset();
      Consume(terms.value(), _job.meta);
    }
    return false;
  }
  constexpr size_t kTermBatch = 128;
  bytes_view term_batch[kTermBatch];
  PostingRows posting_batch[kTermBatch];
  while (budget != 0) {
    const size_t n =
      terms.NextTermsWithPostings(term_batch, posting_batch, features);
    if (n == 0) {
      EndTerms();
      return true;
    }
    for (size_t i = 0; i != n; ++i) {
      PostingMeta meta;
      _pw.WritePostings(posting_batch[i], meta, _job.tee);
      budget -= std::min<uint64_t>(budget, uint64_t{meta.docs_count} + 1);
      Consume(term_batch[i], meta);
    }
  }
  return false;
}

void FieldWriter::EndTerms() {
  EndField(_job.reader->id(), _job.props, _job.total_freq, _job.docs_sum);
  _job = {};
  if (_encoder.Coded()) {
    Cut();
  }
  _records.Close();
  if (_ranges.Active() && _ranges.Height() != 0) {
    auto& head = _heads.back();
    SDB_ASSERT(head.term_count > 1 && head.levels.empty());
    head.levels.reserve(_ranges.Height());
    _levels = {};
    BeginLevel();
    _phase = Phase::Levels;
    return;
  }
  ResetField();
  _phase = Phase::Idle;
}

void FieldWriter::BeginLevel() {
  _min.clear();
  _terms = 0;
  _first_block = kNoBlock;
  _index.Reset(GatesTerms(_dict.member, _width));
  _records.Start(_heads.back().features);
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
    _records.Close();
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
    _first_entry = _encoder.Count() - 1;
    _first_record = static_cast<uint32_t>(_records.Bytes());
  }
}

bool FieldWriter::Append(bytes_view term, const PostingMeta& meta) {
  auto& run = _records.Open();
  const auto staged = run.Stage(meta);
  const uint64_t records = _records.Bytes() + run.SizeOf(staged);
  if (!_encoder.Append(_key_prefix, term, records, OwnsBlock())) {
    return false;
  }
  run.Commit(meta, staged);
  return true;
}

void FieldWriter::FeedIndex() {
  const auto prefix = _key_prefix.size();
  const auto first = _first_block == _blocks ? _first_entry : 0;
  _index.Add(_encoder.Count() - first, [&](uint32_t i) {
    return _encoder.Key(first + i).substr(prefix);
  });
}

void FieldWriter::Cut() {
  if (_encoder.Empty()) {
    return;
  }
  const auto first = _encoder.Key(0);
  if (_blocks != 0) {
    _separators.arena.append(
      first.substr(0, CommonPrefixLength(bytes_view{_last}, first) + 1));
    _separators.offsets.push_back(
      static_cast<uint32_t>(_separators.arena.size()));
  }
  _last.assign(_encoder.Key(_encoder.Count() - 1));
  _records.Close();
  const uint64_t size = _encoder.Seal(_records.Bytes());
  WriteBlock(size);
  _encoder.Reset();
  _records.Restart();
}

void FieldWriter::WriteBlock(uint64_t size) {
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
  _encoder.Serialize(out, _records);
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
  head.fsst_table = _encoder.TakeFsstTable();
  EndKeyed(head);
}

void FieldWriter::EndKeyed(FieldHead& head) {
  const uint32_t last = _encoder.Count() - 1;
  head.max = ViewCast<char>(_encoder.Key(last).substr(_key_prefix.size()));
  head.first_block = _first_block;
  head.first_entry = _first_entry;
  head.first_record = _first_record;
  head.last_block = _blocks;
  head.last_entry = last;
  if (_first_block != _blocks) {
    FeedIndex();
    if (_index.Gated()) {
      _sections.push_back(_index.Finish());
    }
  }
}

void FieldWriter::ResetField() noexcept {
  _ranges.Clear();
  _min.clear();
  _terms = 0;
  _first_block = kNoBlock;
  _encoder.EndField();
}

void FieldWriter::Reset() noexcept {
  _queue.clear();
  _queued = 0;
  _phase = Phase::Idle;
  _ending = false;
  _job = {};
  _levels = {};
  _slot = {};
  _indexes = {};
  ResetField();
  _encoder.Reset();
  _records.Clear();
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

void FieldWriter::WriteIndex(FieldHead& head) {
  auto& prefix = _indexes.prefix;
  prefix.clear();
  AppendOrdinal(prefix, _indexes.ordinal++, _ordinal_bytes);
  const uint32_t blocks = head.last_block - head.first_block + 1;
  if (blocks == 1) {
    return;
  }
  DictSections sections;
  if (GatesTerms(head.member, head.width)) {
    sections = std::move(_sections[_indexes.gated++]);
  }
  auto& out = Out();
  const auto at = out.Position();
  DictIndex{head, prefix, blocks, _separators, std::move(sections)}.Write(out);
  head.index.size = out.Position() - at;
}

bool FieldWriter::StepIndexes(uint64_t& budget) {
  while (budget != 0 && _indexes.head != _heads.size()) {
    auto& head = _heads[_indexes.head];
    if (head.term_count == 1) {
      ++_indexes.head;
      continue;
    }
    auto& dict =
      _indexes.level == 0 ? head : head.levels[_indexes.level - 1];
    budget -= std::min<uint64_t>(budget, dict.last_block - dict.first_block + 1);
    WriteIndex(dict);
    if (_indexes.level++ == head.levels.size()) {
      _indexes.level = 0;
      ++_indexes.head;
    }
  }
  return _indexes.head == _heads.size();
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
