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

#include <cstdint>
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "iresearch/formats/basic_term_reader.hpp"
#include "iresearch/formats/field_sink.hpp"
#include "iresearch/formats/flush_state.hpp"
#include "iresearch/formats/index/term_dict_assembler.hpp"
#include "iresearch/formats/index/term_dict_block_writer.hpp"
#include "iresearch/formats/index/term_dict_format.hpp"
#include "iresearch/formats/index/term_dict_index.hpp"
#include "iresearch/formats/index/term_dict_meta.hpp"
#include "iresearch/formats/index/term_dict_part.hpp"
#include "iresearch/formats/index/term_dict_ranges.hpp"
#include "iresearch/formats/index/term_dict_records.hpp"
#include "iresearch/formats/posting/writer.hpp"
#include "iresearch/index/field_meta.hpp"

namespace irs::term_dict {

class FieldWriter final : public FieldSink {
 public:
  explicit FieldWriter(bool compaction) noexcept : _compaction{compaction} {}

  FieldWriter(const FieldWriter&) = delete;
  FieldWriter& operator=(const FieldWriter&) = delete;

  void prepare(const FlushState& state, uint64_t keyed_dicts) final;
  void write(DictRef dict, const BasicTermReader& reader) final {
    Start(dict, reader);
    Drain();
  }
  void WriteSlot(field_id id, DictRef dict,
                 std::span<const doc_id_t> docs) final;
  void WriteSlot(field_id id, DictRef dict, TermPostings& docs) final {
    StartSlot(id, dict, docs);
    Drain();
  }
  void end() final {
    StartEnd();
    Drain();
  }

  void Start(DictRef dict, const BasicTermReader& reader);
  void StartSlot(field_id id, DictRef dict, TermPostings& docs);
  void StartSplit(DictRef dict, const BasicTermReader& reader,
                  const DictFsst& fsst, const SplitDocs& docs);
  void StartAppend(DictPart& part);
  void StartEndSplit();
  void StartEnd();
  bool Step(uint64_t budget);

  uint32_t OrdinalWidth() const noexcept { return _ordinal_bytes; }
  PostingsInputs TakePostings() noexcept { return _pw.TakeInputs(); }

 private:
  enum class Phase : uint8_t {
    Idle,
    Terms,
    Levels,
    Slot,
    Append,
    SplitEnd,
    Sections,
    Indexes,
  };

  enum class Job : uint8_t {
    Terms,
    Slot,
    Split,
    Append,
    EndSplit,
  };

  struct Queued {
    Job job = Job::Terms;
    DictRef dict;
    const BasicTermReader* reader = nullptr;
    TermPostings* slot = nullptr;
    DictPart* part = nullptr;
    const DictFsst* fsst = nullptr;
    const SplitDocs* docs = nullptr;
    field_id id = field_limits::invalid();
  };

  void Drain() {
    while (Step(kNoBudget)) {
    }
  }
  void QueueClustersBefore(field_id id, DictMember member);
  void BeginQueued(const Queued& queued);
  void BeginTerms(DictRef dict, const BasicTermReader& reader);
  bool StepTerms(uint64_t& budget);
  void EndTerms();
  void BeginLevel();
  bool StepLevels(uint64_t& budget);
  bool StepSlot(uint64_t& budget);
  void BeginSplit(DictRef dict, const BasicTermReader& reader,
                  const DictFsst& fsst, const SplitDocs& docs);
  void BeginAppend(DictPart& part);
  bool StepAppend(uint64_t& budget);
  bool StepSplitEnd(uint64_t& budget);
  void WriteSplitBlock(DictPart::Block& block);
  void EndSplit();
  bool StepSections(uint64_t& budget);
  void BeginIndexes();
  bool StepIndexes(uint64_t& budget);
  void EndIndexes();
  void AddTerm(bytes_view term, const PostingMeta& meta);
  void Begin(field_id id, DictRef dict) noexcept;
  void BeginDict(DictRef dict, const BasicTermReader& reader,
                 const FieldProperties& props, uint64_t precomputed_docs_count);
  void EndDict();
  void BeginSlot(field_id id, DictRef dict);
  void EndSlot(field_id id, const PostingMeta& meta);
  bool OwnsBlock() const noexcept;
  void Add(bytes_view term, const PostingMeta& meta);
  void Commit(bytes_view term, const PostingMeta& meta);
  void AssignOrdinal();
  void FeedIndex(const BlockBuilder& block);
  bool Append(bytes_view term, const PostingMeta& meta);
  void Cut();
  duckdb::WriteStream& Out();
  void WriteBlock(const BlockBuilder& block, const BlockRecords& records,
                  uint64_t size);
  void EndField(field_id id, const FieldProperties& props, uint64_t total_freq,
                uint64_t docs_sum);
  void EndKeyed(FieldHead& head);
  void SetBounds(FieldHead& head, bytes_view last_key, uint32_t last_block,
                 uint32_t last_entry);
  void ResetField() noexcept;
  void Reset() noexcept;

  struct Totals {
    uint64_t docs = 0;
    uint64_t docs_sum = 0;
    uint64_t total_freq = 0;
    bool has_score_bounds = false;
  };

  FieldHead& AddHead(field_id id, const FieldProperties& props,
                     const Totals& totals);

  struct TermsJob {
    const BasicTermReader* reader = nullptr;
    FieldProperties props;
    TermCursor cursor;
  };

  struct LevelsJob {
    size_t level = 0;
    uint32_t entry = 0;
  };

  struct SlotJob {
    TermPostings* docs = nullptr;
    PostingMeta meta;
    field_id id = field_limits::invalid();
  };

  struct SplitJob {
    const DictFsst* fsst = nullptr;
    const SplitDocs* docs = nullptr;
    FieldProperties props;
    field_id id = field_limits::invalid();
    uint64_t doc_count = 0;
    uint64_t total_freq = 0;
    uint64_t docs_sum = 0;
    std::vector<DictPart::Block> pending;
    uint32_t last_entry = 0;
    bool fsst_used = false;
    DictPart* part = nullptr;
    PostingsBases shift;
    size_t stream = 0;
    uint64_t copied = 0;
    size_t block = 0;
    size_t word = 0;
    bstring copy;
  };

  struct IndexesJob {
    bstring prefix;
    uint64_t blocks_end = 0;
    size_t head = 0;
    size_t level = 0;
    size_t gated = 0;
    uint32_t ordinal = 0;
  };

  std::vector<Queued> _queue;
  size_t _queued = 0;
  Phase _phase = Phase::Idle;
  bool _ending = false;
  bool _index_pending = false;
  TermsJob _job;
  LevelsJob _levels;
  SlotJob _slot;
  SplitJob _split;
  IndexesJob _indexes;
  PostingsWriter _pw;
  BlockAssembler _assembler;
  RangeWriter _ranges;
  std::vector<SpanningBlock> _spans;
  std::vector<FieldHead> _heads;
  DictIndexBuilder _index;
  bstring _key_prefix;
  bstring _min;
  bstring _last;
  Separators _separators;
  std::vector<DictSections> _sections;
  std::vector<const BasicTermReader*> _clusters;
  size_t _next_cluster = 0;
  PostingMeta _single;
  IndexWriter* _idx = nullptr;
  duckdb::WriteStream* _out = nullptr;
  uint64_t _docs = 0;
  uint64_t _terms = 0;
  uint64_t _first_page = 0;
  uint32_t _blocks = 0;
  uint32_t _width = 0;
  uint32_t _ordinal = 0;
  uint32_t _ordinal_bytes = 1;
  field_id _last_id = field_limits::invalid();
  DictRef _dict;
  uint32_t _first_block = 0;
  uint32_t _first_entry = 0;
  uint32_t _first_record = 0;
  const bool _compaction;
};

}  // namespace irs::term_dict
