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

#include "iresearch/utils/debug/assert.hpp"
#include <memory>

#include "iresearch/formats/utils.hpp"
#include "iresearch/formats/posting/common.hpp"
#include "iresearch/formats/posting/stream.hpp"
#include "iresearch/formats/posting/writer.hpp"
#include "iresearch/formats/term_reader.hpp"
#include "iresearch/utils/bits/bytes_io.hpp"

namespace irs {

inline constexpr IndexFeatures kPos = IndexFeatures::Freq | IndexFeatures::Pos;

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

template<typename FieldTraits, typename Factory>
auto PostingsReader::IteratorImpl(IndexFeatures enabled, Factory&& factory) {
  switch (ToIndex(enabled)) {
    case kPosOffs: {
      using Traits = IteratorTraitsImpl<true, true, true>;
      if constexpr ((FieldTraits::Features() & Traits::Features()) ==
                    Traits::Features()) {
        return std::forward<Factory>(factory)
          .template operator()<Traits, FieldTraits>();
      }
    } break;
    case kPos: {
      using Traits = IteratorTraitsImpl<true, true, false>;
      if constexpr ((FieldTraits::Features() & Traits::Features()) ==
                    Traits::Features()) {
        return std::forward<Factory>(factory)
          .template operator()<Traits, FieldTraits>();
      }
    } break;
    case IndexFeatures::Freq: {
      using Traits = IteratorTraitsImpl<true, false, false>;
      if constexpr ((FieldTraits::Features() & Traits::Features()) ==
                    Traits::Features()) {
        return std::forward<Factory>(factory)
          .template operator()<Traits, FieldTraits>();
      }
    } break;
    default:
      break;
  }
  using Traits = IteratorTraitsImpl<false, false, false>;
  return std::forward<Factory>(factory)
    .template operator()<Traits, FieldTraits>();
}

template<typename Factory>
auto PostingsReader::IteratorImpl(IndexFeatures field_features,
                                  IndexFeatures required_features,
                                  Factory&& factory) {
  // get enabled features as the intersection
  // between requested and available features
  const auto enabled = field_features & required_features;

  switch (ToIndex(field_features)) {
    case kPosOffs: {
      using FieldTraits = IteratorTraitsImpl<true, true, true>;
      return IteratorImpl<FieldTraits>(enabled, std::forward<Factory>(factory));
    }
    case kPos: {
      using FieldTraits = IteratorTraitsImpl<true, true, false>;
      return IteratorImpl<FieldTraits>(enabled, std::forward<Factory>(factory));
    }
    case IndexFeatures::Freq: {
      using FieldTraits = IteratorTraitsImpl<true, false, false>;
      return IteratorImpl<FieldTraits>(enabled, std::forward<Factory>(factory));
    }
    default: {
      using FieldTraits = IteratorTraitsImpl<false, false, false>;
      return IteratorImpl<FieldTraits>(enabled, std::forward<Factory>(factory));
    }
  }
}

inline PostingsCursor::ptr PostingsReader::Open(
  PostingsHandles handles, IndexFeatures field_features,
  IndexFeatures required_features) {
  return IteratorImpl(
    field_features, required_features,
    [&]<typename IteratorTraits, typename FieldTraits> -> PostingsCursor::ptr {
      return Resolve(
        handles.doc, [&]<typename InputType> -> PostingsCursor::ptr {
          return std::make_unique<
            PostingsStream<IteratorTraits, FieldTraits, InputType>>(
            handles.doc, handles.pos, handles.pay);
        });
    });
}

inline void PostingsReader::ForEachDoc(PostingsHandles handles,
                                       IndexFeatures field_features,
                                       const PostingMeta& meta,
                                       TermReader::Acceptor acceptor) {
  IteratorImpl(
    field_features, IndexFeatures::None,
    [&]<typename IteratorTraits, typename FieldTraits> {
      Resolve(handles.doc, [&]<typename InputType> {
        PostingsStream<IteratorTraits, FieldTraits, InputType> stream{
          handles.doc, handles.pos, handles.pay};
        stream.Reset(meta, {});
        doc_id_t docs[doc_limits::kBlockSize];
        while (const auto n = stream.NextDocs(docs, nullptr)) {
          for (uint32_t i = 0; i != n; ++i) {
            SDB_ASSERT(doc_limits::valid(docs[i]));
            if (!acceptor(docs[i])) {
              return;
            }
          }
        }
      });
    });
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
