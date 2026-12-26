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
#include <iresearch/storage/external_file_cache/external_file_cache.hpp>
#include <limits>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/formats/index/term_dict_format.hpp"
#include "iresearch/formats/index/term_dict_index.hpp"
#include "iresearch/formats/index/term_dict_meta.hpp"
#include "iresearch/formats/index/term_dict_store.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/index/field_meta.hpp"
#include "iresearch/utils/fsst.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

class SegmentReader;

}  // namespace irs
namespace irs::term_dict {

struct PinnedRange {
  duckdb::FilePin pinned;
  uint64_t start = std::numeric_limits<uint64_t>::max();
};

class TermReaderImpl final : public TermReader {
 public:
  TermReaderImpl(const SegmentReader& owner, FieldHead&& head,
                 bytes_view prefix,
                 std::span<const TermReaderImpl> levels = {});

  using TermReader::iterator;
  SeekTermIterator::ptr iterator() const final;
  SeekTermIterator::ptr IteratorUntil(bytes_view upper) const final;
  SeekTermIterator::ptr iterator(const RegexpAcceptor& a) const final;
  SeekTermIterator::ptr iterator(const LevenshteinAcceptor& a) const final;
  SeekTermIterator::ptr iterator(
    const LevenshteinPrefixAcceptor& a) const final;
  SeekTermIterator::ptr iterator(const RegexpConjunction& a) const final;
  SeekTermIterator::ptr iterator(const FuzzyConjunction& a) const final;

  PostingMeta Lookup(bytes_view term) const final;
  void LookupBatch(size_t count, TermAt term, FoundTerm found) const final;
  void ReadDocs(bytes_view term, Acceptor acceptor) const final;
  void ReadDocs(const PostingMeta& meta, Acceptor acceptor) const final;
  bool CoverRange(bytes_view from, bytes_view to,
                  TermVisitor visit) const final;
  void VisitRecords(RecordVisitor visit) const final;

  bool Prefetch(bytes_view term) const final;
  bool PrefetchRange(bytes_view from, bytes_view to) const final;
  PostingsHandles Handles() const noexcept final;

  const FieldMeta& meta() const noexcept final { return _meta; }
  size_t size() const noexcept final { return _terms; }
  uint64_t docs_count() const noexcept final { return _docs; }
  uint64_t total_term_freq() const noexcept final { return _total_term_freq; }
  bytes_view min() const noexcept final { return _index.MinTerm(); }
  bytes_view max() const noexcept final { return _index.MaxTerm(); }
  uint64_t CountTerms(bytes_view from, bytes_view to) const final;
  void SampleRuns(
    bytes_view from, bytes_view to, uint64_t runs,
    absl::FunctionRef<bool(std::span<const bytes_view>)> visit) const final;
  void SampleKeys(uint64_t step, uint64_t offset,
                  absl::FunctionRef<void(bytes_view, bytes_view, uint64_t)>
                    visit) const final;
  bool HasScoreBounds() const noexcept final { return _has_score_bounds; }

  const BlockStore& Store() const noexcept;
  const DictIndex& Index() const noexcept { return _index; }
  uint64_t MemoryBytes() const noexcept;
  uint32_t Blocks() const noexcept { return _index.Blocks(); }
  bool OneBlock() const noexcept { return _index.OneBlock(); }
  bytes_view KeyPrefix() const noexcept { return _index.KeyPrefix(); }
  const fsst::Decoder* Fsst() const noexcept { return _fsst.get(); }
  uint32_t FirstEntry() const noexcept { return _first_entry; }
  uint32_t FirstRecord() const noexcept { return _first_record; }
  uint32_t LastEntry() const noexcept { return _last_entry; }
  bytes_view Block(size_t block, PinnedRange& pinned) const;
  void HintBlock(uint32_t block) const noexcept;
  uint64_t BlockOffset(size_t block) const noexcept;
  std::span<const TermReaderImpl> RangeLevels() const noexcept {
    return _range_levels;
  }

 private:
  bool Excludes(bytes_view term) const noexcept;
  bool PrefetchBlocks(uint32_t begin, uint32_t end) const noexcept;
  const byte_type* PinBlock(size_t block, PinnedRange& pinned) const;

  const SegmentReader* _owner;
  FieldMeta _meta;
  uint64_t _terms;
  uint64_t _docs;
  DictIndex _index;
  uint32_t _first_block = 0;
  uint32_t _first_entry = 0;
  uint32_t _first_record = 0;
  uint32_t _last_entry = 0;
  uint64_t _total_term_freq;
  bool _has_score_bounds;
  std::span<const TermReaderImpl> _range_levels;
  std::unique_ptr<fsst::Decoder> _fsst;
};

}  // namespace irs::term_dict
