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

#include "iresearch/formats/basic_term_reader.hpp"
#include "iresearch/formats/posting/writer.hpp"
#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/formats/term_dict/block_writer.hpp"
#include "iresearch/formats/term_dict/records.hpp"
#include "iresearch/index/features.hpp"
#include "iresearch/index/field_meta.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/string/string.hpp"

namespace irs::term_dict {

struct TermCursor {
  template<typename OnTerm>
  void Consume(bytes_view term, const PostingRecord& posting,
               OnTerm&& on_term) {
    const auto& meta = posting.meta;
    const bool freq = IsSubsetOf(IndexFeatures::Freq, features);
    if (freq) {
      total_freq += meta.freq;
    }
    if (meta.docs_count == 0) {
      return;
    }
    docs_sum += meta.docs_count;
    if (!freq) {
      total_freq += meta.docs_count;
    }
    on_term(term, posting);
  }

  template<typename OnTerm>
  bool Step(PostingsWriter& pw, uint64_t& budget, OnTerm&& on_term) {
    while (budget != 0) {
      if (!postings) {
        if (!terms->next()) {
          return true;
        }
        --budget;
        record = {};
        postings = &terms->postings();
        pw.OpenTerm(record);
      }
      if (!pw.WriteDocs(*postings, record, tee, budget)) {
        return false;
      }
      pw.CloseTerm(record);
      postings = nullptr;
      Consume(terms->value(), record, on_term);
    }
    return false;
  }

  template<typename OnTerm>
  void WriteBatches(PostingsWriter& pw, OnTerm&& on_term) {
    constexpr size_t kTermBatch = 128;
    bytes_view term_batch[kTermBatch];
    PostingRows posting_batch[kTermBatch];
    while (const size_t n = terms->NextTermsWithPostings(
             term_batch, posting_batch, features)) {
      for (size_t i = 0; i != n; ++i) {
        PostingRecord posting;
        pw.WritePostings(posting_batch[i], posting, tee);
        Consume(term_batch[i], posting, on_term);
      }
    }
  }

  TermOnlyIterator* terms = nullptr;
  TermPostings* postings = nullptr;
  PostingRecord record;
  DocTee tee;
  IndexFeatures features = IndexFeatures::None;
  uint64_t total_freq = 0;
  uint64_t docs_sum = 0;
};

struct BlockAssembler {
  BlockEncoder encoder;
  BlockRecords records;
};

struct DictTerms {
  uint64_t count = 0;
  bstring min;
  PostingRecord single;
};

inline bool CountTerm(DictTerms& terms, bytes_view term,
                      const PostingRecord& record) {
  if (terms.count++ != 0) {
    return false;
  }
  terms.min.assign(term);
  terms.single = record;
  return true;
}

inline void ClearTerms(DictTerms& terms) noexcept {
  terms.count = 0;
  terms.min.clear();
}

inline void BeginPostings(PostingsWriter& pw, const FieldProperties& props,
                          TermPayloadWriter* payload,
                          uint64_t precomputed_docs_count) {
  pw.SetTermPayloadWriter(payload);
  pw.BeginField(props, precomputed_docs_count);
}

inline TermCursor StartTerms(BlockAssembler& assembler,
                             const PostingsWriter& pw,
                             const BasicTermReader& reader,
                             const FieldProperties& props, uint32_t width,
                             const DictFsst* fsst, DocTee tee) {
  assembler.records.Start(props.index_features, pw.HasScoreBounds());
  if (fsst) {
    assembler.encoder.StartField(*fsst, width);
  } else {
    assembler.encoder.StartField(reader, width);
  }
  return {
    .terms = &reader.iterator(),
    .tee = tee,
    .features = props.index_features,
  };
}

inline bool AppendTerm(BlockAssembler& assembler, bytes_view prefix,
                       bytes_view term, const PostingRecord& record,
                       bool owns) {
  auto& run = assembler.records.Open();
  const auto staged = run.Stage(record);
  const uint64_t records = assembler.records.Bytes() + run.SizeOf(staged);
  if (!assembler.encoder.Append(prefix, term, records, owns)) {
    return false;
  }
  run.Commit(record, staged);
  return true;
}

template<typename Owns, typename Cut>
void AppendOrCut(BlockAssembler& assembler, bytes_view prefix, bytes_view term,
                 const PostingRecord& record, Owns&& owns, Cut&& cut) {
  if (AppendTerm(assembler, prefix, term, record, owns())) {
    return;
  }
  SDB_ASSERT(!assembler.encoder.Empty());
  cut();
  [[maybe_unused]] const bool appended =
    AppendTerm(assembler, prefix, term, record, owns());
  SDB_ASSERT(appended);
}

template<typename Sink>
void SealBlock(BlockAssembler& assembler, Sink&& sink) {
  if (assembler.encoder.Empty()) {
    return;
  }
  assembler.records.Close();
  const uint64_t records = assembler.records.Bytes();
  const uint64_t size = assembler.encoder.Seal(records);
  sink(assembler.encoder.Block(), assembler.records, size, records);
  assembler.encoder.Reset();
  assembler.records.Restart();
}

}  // namespace irs::term_dict
