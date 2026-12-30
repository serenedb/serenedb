////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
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
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/formats/column/columns_writer.hpp"
#include "iresearch/formats/field_writer.hpp"
#include "iresearch/formats/norm/segment_writer.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/docs_mask/document_mask.hpp"
#include "iresearch/index/files.hpp"
#include "iresearch/index/flush_order.hpp"
#include "iresearch/index/inverter/fields_inverter.hpp"
#include "iresearch/index/merge/sort_spec.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/index/segment/segment.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/io/buffer/releasable_memory.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs {

struct SegmentWriterOptions {
  ScorerPtr scorer;
  const IndexFieldOptions* field_options = nullptr;
  const Workers* workers = nullptr;
  const std::vector<SortKey>* sort = nullptr;
  duckdb::ReleasableMemory* releasable = nullptr;
};

struct SegmentLimits {
  doc_id_t docs = doc_limits::kMaxDocs;
  size_t memory = std::numeric_limits<size_t>::max();
};

struct WrittenSegment {
  SegmentView View() const noexcept {
    return {*segment, deleted.get(), nullptr, 0};
  }

  std::shared_ptr<const Segment> segment;
  std::shared_ptr<const DocumentMask> deleted;
  TrackedVector<doc_id_t> fed_docs;
};

void SyncSegments(std::span<const WrittenSegment> segments);

WrittenSegment MakePiece(FileTracker& tracker, uint64_t id, uint32_t docs,
                         std::shared_ptr<SegmentReader>&& reader,
                         SegmentNorms norms, PostingsInputs&& postings,
                         std::shared_ptr<const DocumentMask> deleted);

class SegmentWriter {
 public:
  class Batch {
   public:
    Batch(SegmentWriter& writer, doc_id_t size = 1);
    Batch(Batch&& other) noexcept
      : _writer{std::exchange(other._writer, nullptr)}, _doc{other._doc} {}
    Batch& operator=(Batch&&) = delete;
    ~Batch() noexcept;

    explicit operator bool() const noexcept { return _writer->Valid(); }
    std::string_view Error() const noexcept { return _writer->Error(); }
    doc_id_t DocId() const noexcept { return _doc; }
    void NextFieldBatch() noexcept { _doc = _writer->_batch_first; }

    template<typename... Args>
    bool WithField(Args&&... args) const {
      return _writer->WithField(std::forward<Args>(args)...);
    }
    template<typename... Args>
    bool WithMemberDocs(Args&&... args) const {
      return _writer->WithMemberDocs(std::forward<Args>(args)...);
    }
    template<typename... Args>
    bool WithTokens(Args&&... args) const {
      return _writer->WithTokens(std::forward<Args>(args)...);
    }
    template<typename... Args>
    bool WithEntryTokens(Args&&... args) const {
      return _writer->WithEntryTokens(std::forward<Args>(args)...);
    }
    ColWriter* Columns() const noexcept { return _writer->Columns(); }

   private:
    SegmentWriter* _writer;
    doc_id_t _doc;
  };

  SegmentWriter(std::shared_ptr<const SegmentDirectory> directory,
                const SegmentWriterOptions& options);
  SegmentWriter(const SegmentWriter&) = delete;
  SegmentWriter& operator=(const SegmentWriter&) = delete;
  ~SegmentWriter();

  void Start(uint64_t id);
  void Keep(const Segment& base, SegmentPart part);
  bool Started() const noexcept { return static_cast<bool>(_tracker); }
  uint32_t Docs() const noexcept { return _docs; }
  bool Full(const SegmentLimits& limits, doc_id_t batch) const noexcept {
    return limits.memory <= MemoryActive() || limits.docs - _docs < batch;
  }

  template<typename Func>
  bool WithField(field_id id, DictRef dict, IndexFeatures index_features,
                 Func&& func) {
    auto* slot = Field(id, dict, index_features);
    if (!slot) [[unlikely]] {
      return false;
    }
    return WithSlot(*slot, std::forward<Func>(func));
  }

  template<typename Func>
  bool WithMemberDocs(field_id id, DictLayout layout, Func&& func) {
    if (!_valid) [[unlikely]] {
      return false;
    }
    auto docs = _fields.Docs(id, layout);
    func(docs);
    return true;
  }

  template<typename Func>
  bool WithTokens(field_id id, DictRef dict, IndexFeatures index_features,
                  StoreSink* store, Func&& func) {
    return WithTarget<TokensTarget>(id, dict, index_features, store,
                                    std::forward<Func>(func));
  }

  template<typename Func>
  bool WithEntryTokens(field_id id, DictRef dict, IndexFeatures index_features,
                       Func&& func) {
    return WithTarget<EntriesTarget>(id, dict, index_features, nullptr,
                                     std::forward<Func>(func));
  }

  void CopyRows(const SegmentView& source, std::span<const field_id> columns,
                uint64_t first, uint64_t count);
  bool Remove(doc_id_t doc) noexcept;

  bool Valid() const noexcept { return _valid; }
  std::string_view Error() const noexcept { return _error; }
  duckdb::Allocator& Allocator() const noexcept { return _fields.Allocator(); }
  ColWriter* Columns() noexcept { return _col_writer.get(); }
  size_t MemoryActive() const noexcept;
  size_t StagedColumnBytes() const noexcept {
    return _col_writer ? _col_writer->StagedBytes() : 0;
  }
  size_t MemoryHeld() const noexcept {
    return _removed.ByteSize() + _fields.MemoryActive() + StagedColumnBytes();
  }
  size_t MemoryToFlush() const noexcept {
    return std::max(MemoryHeld(), MemoryActive()) + _fields.ScatterBytes();
  }
  void SetDeferredColumns(bool deferred) noexcept { _deferred = deferred; }
  void SetFieldOptions(
    std::shared_ptr<const IndexFieldOptions> options) noexcept;
  const IndexFieldOptions* ActiveFieldOptions() const noexcept {
    return _field_options ? _field_options.get() : _options.field_options;
  }

  WrittenSegment Flush();
  WrittenSegment Seal();
  void Clear() noexcept;

 private:
  struct CopiedRows {
    SegmentView source;
    uint64_t first;
    uint64_t count;
  };

  struct TokensTarget final : TokenConsumer {
    TokensTarget(SegmentWriter& writer, FieldInverter& slot) noexcept
      : writer{&writer}, slot{&slot} {}

    void Consume(TokenBatch& batch, DocRuns runs) final {
      writer->WithSlot(*slot, [&](FieldInverter& fld) {
        return fld.InvertBlock(batch, runs);
      });
    }

    SegmentWriter* writer;
    FieldInverter* slot;
  };

  struct EntriesTarget final : TokenConsumer {
    EntriesTarget(SegmentWriter& writer, FieldInverter& slot) noexcept
      : writer{&writer}, slot{&slot} {}

    void Consume(TokenBatch& batch, DocRuns runs) final {
      writer->WithSlot(*slot, [&](FieldInverter& fld) {
        return fld.AppendEntries(batch, runs);
      });
    }

    SegmentWriter* writer;
    FieldInverter* slot;
  };

  doc_id_t Begin(doc_id_t size);
  void Finish() noexcept;
  void Rollback() noexcept;
  doc_id_t LastDoc() const noexcept { return _docs - 1; }
  bool KeepsColumns() const noexcept {
    return _kept.from && _kept.part == SegmentPart::Columns;
  }
  bool KeepsIndex() const noexcept {
    return _kept.from && _kept.part == SegmentPart::Index;
  }
  bool Sorts() const noexcept { return _options.sort && !_kept.from; }

  FieldInverter* Field(field_id id, DictRef dict,
                       IndexFeatures index_features) {
    auto* slot = _fields.Emplace(id, dict, index_features);
    if (!IsSubsetOf(index_features, slot->Meta().index_features)) [[unlikely]] {
      _valid = false;
      _error = "the field was created with other index features";
      return nullptr;
    }
    return slot;
  }

  template<typename Func>
  bool WithSlot(FieldInverter& slot, Func&& func) {
    if (!_valid) [[unlikely]] {
      return false;
    }
    if (!func(slot)) [[unlikely]] {
      _valid = false;
      _error = slot.Error();
      return false;
    }
    SDB_ASSERT(!doc_limits::valid(slot.LastDoc()) ||
               slot.LastDoc() <= LastDoc());
    return true;
  }

  template<typename Target, typename Func>
  bool WithTarget(field_id id, DictRef dict, IndexFeatures index_features,
                  StoreSink* store, Func&& func) {
    auto* slot = Field(id, dict, index_features);
    if (!slot) [[unlikely]] {
      return false;
    }
    if (!_token_sink) {
      _token_sink = std::make_unique<TokenSink>(Allocator());
    }
    Target target{*this, *slot};
    _token_sink->Discard();
    _token_sink->Bind(target, store);
    try {
      func(*slot, *_token_sink);
      _token_sink->Finish();
    } catch (...) {
      _token_sink->Discard();
      throw;
    }
    return _valid;
  }

  void CopyColumns();
  void SetDeferral() noexcept;
  void ResetState() noexcept;
  std::shared_ptr<const DocumentMask> TakeRemoved(const DocOrder& order);

  std::shared_ptr<const SegmentDirectory> _directory;
  SegmentWriterOptions _options;
  std::shared_ptr<const IndexFieldOptions> _field_options;
  std::optional<FileTracker> _tracker;
  std::unique_ptr<ColWriter> _col_writer;
  std::optional<SegmentNormsWriter> _norms_writer;
  std::unique_ptr<term_dict::FieldWriter> _field_writer;
  std::unique_ptr<TokenSink> _token_sink;
  FieldsInverter _fields;
  DocumentMaskBuilder _removed;
  std::vector<field_id> _copied_columns;
  TrackedVector<CopiedRows> _copied_rows;
  KeptPart _kept;
  std::string _error;
  uint64_t _id = 0;
  doc_id_t _docs = 0;
  doc_id_t _batch_first = doc_limits::kEOF;
  bool _valid = true;
  bool _deferred = false;
};

}  // namespace irs
