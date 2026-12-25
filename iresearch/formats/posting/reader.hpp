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

#include <iresearch/utils/assert.hpp>
#include <memory>

#include "iresearch/formats/format_utils.hpp"
#include "iresearch/formats/posting/common.hpp"
#include "iresearch/formats/posting/stream.hpp"
#include "iresearch/formats/posting/writer.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/utils/bytes_utils.hpp"

namespace irs {

class PostingsReader final {
 public:
  PostingsHandles Handles() const noexcept {
    return {
      .doc = _doc_file.get(), .pos = _pos_file.get(), .pay = _pay_file.get()};
  }

  void Open(PostingsInputs inputs) noexcept {
    _doc_file = std::move(inputs.doc);
    _pos_file = std::move(inputs.pos);
    _pay_file = std::move(inputs.pay);
  }

  static size_t decode(const byte_type* in, IndexFeatures field_features,
                       bool bounds, PostingRecord& state);

  static PostingsCursor::ptr Open(PostingsHandles handles,
                                  IndexFeatures field_features,
                                  IndexFeatures required_features);

  static void ForEachDoc(PostingsHandles handles, IndexFeatures field_features,
                         const PostingMeta& meta,
                         TermReader::Acceptor acceptor);

 private:
  template<typename FieldTraits, typename Factory>
  static auto IteratorImpl(IndexFeatures enabled, Factory&& factory);


  template<typename Factory>
  static auto IteratorImpl(IndexFeatures field_features,
                           IndexFeatures required_features, Factory&& factory);
  std::shared_ptr<duckdb::InputFile> _doc_file;
  std::shared_ptr<duckdb::InputFile> _pos_file;
  std::shared_ptr<duckdb::InputFile> _pay_file;
};

inline size_t PostingsReader::decode(const byte_type* in,
                                     IndexFeatures features, bool bounds,
                                     PostingRecord& record) {
  const auto* p = in;

  SDB_ASSERT(IndexFeatures::None == (features & IndexFeatures::Vec) ||
             IndexFeatures::None ==
               (features & (IndexFeatures::Pos | IndexFeatures::Offs)));

  record = {};
  auto& posting_meta = record.meta;
  auto& pos = record.pos;
  const bool has_freq = IsSubsetOf(IndexFeatures::Freq, features);
  const auto head = vread<uint64_t>(p);
  const bool single = (head & 1) != 0;
  const auto payload = head >> RecordPayloadShift(has_freq);
  if (single) {
    posting_meta.docs_count = 1;
    posting_meta.first = payload;
    posting_meta.last = posting_meta.first;
  } else {
    posting_meta.docs_count = static_cast<uint32_t>(payload);
  }
  if (has_freq) {
    posting_meta.freq =
      posting_meta.docs_count + ((head & 2) != 0 ? 0 : 1 + vread<uint32_t>(p));
  }

  if (!single) {
    posting_meta.first = vread<uint32_t>(p);
    posting_meta.last =
      posting_meta.first + vread<uint32_t>(p) + (posting_meta.docs_count - 1);
    if (bounds) {
      posting_meta.best_freq = vread<uint32_t>(p);
      posting_meta.best_norm = vread<uint32_t>(p);
    }
    switch (ShapeOf(posting_meta)) {
      case PostingShape::Stream:
        posting_meta.doc_start = vread<uint64_t>(p);
        break;
      case PostingShape::Pair:
        posting_meta.index = posting_meta.freq > 2 ? 1 + vread<uint32_t>(p)
                                                   : posting_meta.freq / 2;
        break;
      default:
        break;
    }
  }
  if (IsSubsetOf(IndexFeatures::Pos, features)) {
    pos.pos_start = vread<uint64_t>(p);
    if (IsSubsetOf(IndexFeatures::Offs, features)) {
      pos.pay_start = vread<uint64_t>(p);
    }
    pos.pos_offset = vread<uint32_t>(p);
    if (pos_limits::kBlockSize < posting_meta.freq) {
      pos.pos_extent = vread<uint32_t>(p);
      if (IsSubsetOf(IndexFeatures::Offs, features)) {
        pos.pay_extent = vread<uint32_t>(p);
      }
    }
  } else if (IsSubsetOf(IndexFeatures::Vec, features)) {
    pos.pay_start = vread<uint64_t>(p);
    pos.pos_offset = vread<uint32_t>(p);
  }

  if (doc_limits::kBlockSize < posting_meta.docs_count) {
    posting_meta.index = vread<uint32_t>(p);
  }

  SDB_ASSERT(p >= in);
  return size_t(std::distance(in, p));
}

inline PostingsCursor::ptr OpenPostings(const TermReader& reader,
                                        IndexFeatures required) {
  return PostingsReader::Open(reader.Handles(), reader.meta().index_features,
                              required);
}

inline void ReadPostingDocs(const TermReader& field, const PostingMeta& meta,
                            TermReader::Acceptor acceptor) {
  if (meta.docs_count == 0) {
    return;
  }
  if (IsInline(meta)) {
    const auto span = InlineSpan::Of(meta);
    for (auto doc = span.first; !doc_limits::eof(doc);
         doc = span.Seek(doc + 1)) {
      if (!acceptor(doc)) {
        return;
      }
    }
    return;
  }
  PostingsReader::ForEachDoc(field.Handles(), field.meta().index_features, meta,
                             acceptor);
}

}  // namespace irs
