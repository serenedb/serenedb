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

#include <absl/container/inlined_vector.h>

#include <cstdint>
#include <string_view>

#include "iresearch/analysis/dict/string_table.hpp"
#include "iresearch/analysis/token_sink.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/search/offsets/root.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/function/search/highlight/positional_match.hpp"
#include "server/function/search/highlight/token_pattern.hpp"

namespace sdb::connector::highlight {

class QueryMatcher final : private irs::TokenConsumer {
 public:
  QueryMatcher(const irs::Filter& filter, irs::field_id field, size_t limit);

  irs::TokenSink& Begin(const irs::TokenTraits& traits, duckdb::Vector& result);
  void Finish(uint32_t rows);

 private:
  using Parts = absl::InlinedVector<TokenPositions*, 1>;

  void Add(const irs::Filter& filter, irs::field_id field);
  void Add(const irs::ByPhraseOptions& phrase);
  void Add(const irs::ByNGramSimilarityOptions& ngrams);
  void AddWord(irs::bytes_view word, TokenPositions* part);

  void Consume(irs::TokenBatch& batch, irs::DocRuns runs) final;
  void AddHit(uint32_t start, uint32_t end);
  void WriteRowsUntil(uint32_t row);
  void WriteRow();

  irs::analysis::dict::StringMap<std::string_view, Parts> _words;
  irs::TrackedVector<TokenPattern> _patterns;
  irs::TrackedVector<PositionalMatch::ptr> _positional;
  irs::TrackedVector<irs::offsets::Range> _hits;
  irs::TokenSink _sink;
  duckdb::Vector* _result = nullptr;
  duckdb::list_entry_t* _rows = nullptr;
  size_t _limit;
  size_t _row_begin = 0;
  uint64_t _word_slots = 0;
  uint32_t _row = 0;
  uint32_t _pos = 0;
  bool _dense = true;
};

}  // namespace sdb::connector::highlight
