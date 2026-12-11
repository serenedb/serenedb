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
#include <string>

#include "iresearch/formats/basic_term_reader.hpp"
#include "iresearch/formats/index/term_dict_block_writer.hpp"
#include "iresearch/formats/index/term_dict_records.hpp"
#include "iresearch/formats/posting/writer.hpp"
#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/index/index_features.hpp"
#include "iresearch/index/iterators.hpp"
#include "iresearch/utils/string.hpp"

namespace irs::term_dict {

struct TermCursor {
  template<typename OnTerm>
  void Consume(bytes_view term, const PostingMeta& meta, OnTerm&& on_term) {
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
    on_term(term, meta);
  }

  template<typename OnTerm>
  bool Step(PostingsWriter& pw, uint64_t& budget, OnTerm&& on_term) {
    while (budget != 0) {
      if (!postings) {
        if (!terms->next()) {
          return true;
        }
        --budget;
        meta = {};
        postings = terms->postings(features);
        pw.OpenTerm(meta);
      }
      if (!pw.WriteDocs(*postings, meta, tee, budget)) {
        return false;
      }
      pw.CloseTerm(meta);
      postings.reset();
      Consume(terms->value(), meta, on_term);
    }
    return false;
  }

  TermOnlyIterator::ptr terms;
  TermPostings::ptr postings;
  PostingMeta meta;
  DocTee tee;
  IndexFeatures features = IndexFeatures::None;
  uint64_t total_freq = 0;
  uint64_t docs_sum = 0;
};

class BlockAssembler {
 public:
  void StartField(const BasicTermReader& reader, uint32_t width) noexcept {
    _encoder.StartField(reader, width);
  }
  void StartField(const DictFsst& fsst, uint32_t width) noexcept {
    _encoder.StartField(fsst, width);
  }
  std::string TakeFsstTable() noexcept { return _encoder.TakeFsstTable(); }
  bool FsstUsed() const noexcept { return _encoder.FsstUsed(); }
  void EndField() noexcept { _encoder.EndField(); }

  void StartRun(IndexFeatures features) noexcept { _records.Start(features); }
  void CloseRun() { _records.Close(); }

  bool Empty() const noexcept { return _encoder.Empty(); }
  uint32_t Count() const noexcept { return _encoder.Count(); }
  bytes_view Key(uint32_t entry) const noexcept { return _encoder.Key(entry); }
  bool Coded() const noexcept { return _encoder.Coded(); }
  uint64_t RecordBytes() const noexcept { return _records.Bytes(); }

  bool Append(bytes_view prefix, bytes_view term, const PostingMeta& meta,
              bool owns) {
    auto& run = _records.Open();
    const auto staged = run.Stage(meta);
    const uint64_t records = _records.Bytes() + run.SizeOf(staged);
    if (!_encoder.Append(prefix, term, records, owns)) {
      return false;
    }
    run.Commit(meta, staged);
    return true;
  }

  template<typename Sink>
  void Seal(Sink&& sink) {
    _records.Close();
    const uint64_t records = _records.Bytes();
    const uint64_t size = _encoder.Seal(records);
    sink(_encoder.Block(), _records, size, records);
    _encoder.Reset();
    _records.Restart();
  }

  void Clear() noexcept {
    _encoder.Reset();
    _records.Clear();
  }

 private:
  BlockEncoder _encoder;
  BlockRecords _records;
};

}  // namespace irs::term_dict
