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

#include <absl/algorithm/container.h>

#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/formats/column/col_writer.hpp"
#include "iresearch/formats/column/norms_writer.hpp"
#include "iresearch/formats/column/segment_columns.hpp"
#include "iresearch/formats/index/field_writer.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/index/document_mask.hpp"
#include "iresearch/index/inverter/fields_inverter.hpp"
#include "iresearch/index/segment.hpp"
#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/scorers/scorer.hpp"
#include "iresearch/store/storage.hpp"
#include "iresearch/utils/parallel_for.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

struct SegmentWriterOptions {
  ScorerPtr scorer;
  const IndexFieldOptions* field_options = nullptr;
  const Workers* workers = nullptr;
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
};

void SyncSegments(std::span<const WrittenSegment> segments);

WrittenSegment MakePiece(const SegmentDirectory& directory,
                         FileTracker& tracker, uint64_t id, doc_id_t docs,
                         std::vector<std::unique_ptr<ColumnReader>> columns,
                         SegmentNorms norms,
                         std::shared_ptr<SegmentIndex> index,
                         PostingsInputs postings,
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
  SegmentPart Keep(const Segment& base, SegmentPart part,
                   std::span<const field_id> fresh);
  bool Started() const noexcept { return static_cast<bool>(_tracker); }
  doc_id_t Docs() const noexcept { return _docs; }
  bool Full(const SegmentLimits& limits, doc_id_t batch) const noexcept {
    return limits.memory <= MemoryActive() || limits.docs < _docs + batch;
  }

  template<typename Func>
  bool WithField(field_id id, DictRef dict, IndexFeatures index_features,
                 Func&& func) {
    if (Built(id)) {
      return _valid;
    }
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
    if (Built(id)) {
      return true;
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
  doc_id_t LastDoc() const noexcept { return doc_limits::min() + _docs - 1; }
  bool KeepsColumns() const noexcept {
    return _kept.from && _kept.part != SegmentPart::Index;
  }
  bool KeepsIndex() const noexcept {
    return _kept.from && _kept.part == SegmentPart::Index;
  }
  bool Built(field_id id) const noexcept {
    return _kept.part == SegmentPart::Both && _kept.from &&
           !absl::c_linear_search(_fresh, id) && _kept.from->Index().Has(id);
  }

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
    if (Built(id)) {
      return _valid;
    }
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
  void ResetState() noexcept;
  std::shared_ptr<const DocumentMask> TakeRemoved();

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
  std::vector<CopiedRows> _copied_rows;
  KeptPart _kept;
  std::span<const field_id> _fresh;
  std::string _error;
  uint64_t _id = 0;
  doc_id_t _docs = 0;
  doc_id_t _batch_first = doc_limits::eof();
  bool _valid = true;
  bool _deferred = false;
};

}  // namespace irs
