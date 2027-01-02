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

#include "server/function/search/highlight/query_matcher.hpp"

#include <absl/algorithm/container.h>

#include <array>
#include <bit>
#include <utility>

#include "iresearch/search/filters/automaton.hpp"
#include "iresearch/search/filters/boolean.hpp"
#include "iresearch/search/filters/levenshtein.hpp"
#include "iresearch/search/filters/ngram_similarity.hpp"
#include "iresearch/search/filters/phrase.hpp"
#include "iresearch/search/filters/prefix.hpp"
#include "iresearch/search/filters/range.hpp"
#include "iresearch/search/filters/term.hpp"
#include "iresearch/search/match/compiled_phrase.hpp"
#include "iresearch/utils/hash/scatter.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/term_view.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/index_scan/offsets_collector.hpp"

namespace sdb::connector::highlight {
namespace {

size_t WordSlot(const duckdb::string_t& term) noexcept {
  static constexpr auto kShift = irs::ScatterShift(64);
  return irs::ScatteredSlot(std::bit_cast<std::array<uint64_t, 2>>(term)[0],
                            kShift);
}

}  // namespace

QueryMatcher::QueryMatcher(const irs::Filter& filter, irs::field_id field,
                           size_t limit)
  : _limit{limit} {
  Add(filter, field);
  _sink.Bind(*this, nullptr);
}

void QueryMatcher::Add(const irs::Filter& filter, irs::field_id field) {
  if (filter.type() == irs::Type<irs::BooleanFilter>::id()) {
    const auto& boolean = irs::utils::downCast<irs::BooleanFilter>(filter);
    for (const auto occur : {irs::Occur::Must, irs::Occur::Should}) {
      for (const auto& clause : boolean.Terms(occur)) {
        if (clause.field == field &&
            clause.dict == irs::StringLayout::kStrings) {
          AddWord(clause.term, nullptr);
        }
      }
      for (const auto& child : boolean.Filters(occur)) {
        Add(*child, field);
      }
    }
    return;
  }
  const auto add_if = [&]<typename Leaf>(auto&& add) {
    if (filter.type() != irs::Type<Leaf>::id()) {
      return;
    }
    const auto& leaf = irs::utils::downCast<Leaf>(filter);
    if (leaf.field_id() == field &&
        leaf.dict() == irs::StringLayout::kStrings) {
      add(leaf);
    }
  };
  const auto add_word = [&](const irs::ByTerm& leaf) {
    AddWord(leaf.options().term, nullptr);
  };
  const auto add_together = [&](const auto& leaf) { Add(leaf.options()); };
  const auto add_bounds = [&](const auto& leaf) {
    _patterns.emplace_back(leaf.CompileTermPredicate(), nullptr, false);
  };
  const auto add_automaton = [&](const auto& leaf) {
    _patterns.emplace_back(leaf.options().source->Predicate(), nullptr, true);
  };
  add_if.operator()<irs::ByTerm>(add_word);
  add_if.operator()<irs::ByPhrase>(add_together);
  add_if.operator()<irs::ByNGramSimilarity>(add_together);
  add_if.operator()<irs::ByPrefix>(add_bounds);
  add_if.operator()<irs::ByPrefixes>(add_bounds);
  add_if.operator()<irs::ByRange>(add_bounds);
  add_if.operator()<irs::AutomatonFilter>(add_automaton);
  add_if.operator()<irs::LevenshteinAutomatonFilter>(add_automaton);
}

void QueryMatcher::Add(const irs::ByPhraseOptions& phrase) {
  auto* match =
    phrase.size() > 1
      ? _positional.emplace_back(PositionalMatch::Make(phrase)).get()
      : nullptr;
  for (size_t i = 0; const auto& info : phrase) {
    auto* part = match ? &match->Part(i++) : nullptr;
    switch (irs::ByPhraseOptions::KindOf(info.part)) {
      case irs::SlotKind::Term:
        AddWord(irs::ByPhraseOptions::TermOf(info.part), part);
        break;
      case irs::SlotKind::Set:
        for (const auto& word :
             std::get<irs::TermSetOptions>(info.part).terms) {
          AddWord(word, part);
        }
        break;
      case irs::SlotKind::Expansion:
        _patterns.emplace_back(
          irs::PatternOf(info.part, phrase.word_separator()), part,
          !std::holds_alternative<irs::ByPrefixOptions>(info.part) &&
            !std::holds_alternative<irs::ByRangeOptions>(info.part));
        break;
    }
  }
}

void QueryMatcher::Add(const irs::ByNGramSimilarityOptions& options) {
  const auto& ngrams = options.ngrams;
  auto* match =
    ngrams.size() > 1
      ? _positional.emplace_back(PositionalMatch::Make(options)).get()
      : nullptr;
  for (size_t i = 0; i != ngrams.size(); ++i) {
    AddWord(ngrams[i], match ? &match->Part(i) : nullptr);
  }
}

void QueryMatcher::AddWord(irs::bytes_view word, TokenPositions* part) {
  _word_slots |= uint64_t{1}
                 << WordSlot(irs::MakeTermView(irs::ViewCast<char>(word)));
  auto& parts = _words[word];
  if (!absl::c_linear_search(parts, part)) {
    parts.push_back(part);
  }
}

irs::TokenSink& QueryMatcher::Begin(const irs::TokenTraits& traits,
                                    duckdb::Vector& result) {
  _sink.Discard();
  for (const auto& match : _positional) {
    match->Clear();
  }
  _hits.clear();
  _result = &result;
  _rows = duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(result);
  _row_begin = 0;
  _row = 0;
  _pos = 0;
  _dense = !traits.explicit_pos;
  return _sink;
}

void QueryMatcher::Finish(uint32_t rows) {
  _sink.Finish();
  WriteRowsUntil(rows);
  const auto size = 2 * _hits.size();
  duckdb::ListVector::Reserve(*_result, size);
  auto& child = duckdb::ListVector::GetChildMutable(*_result);
  auto* out = duckdb::FlatVector::GetDataMutable<int32_t>(child);
  for (const auto& [start, end] : _hits) {
    *out++ = static_cast<int32_t>(start);
    *out++ = static_cast<int32_t>(end);
  }
  duckdb::ListVector::SetListSize(*_result, size);
}

void QueryMatcher::Consume(irs::TokenBatch& batch, irs::DocRuns runs) {
  const auto word_slots = _word_slots;
  const std::span patterns{_patterns};
  uint32_t i = 0;
  for (const auto& run : runs) {
    WriteRowsUntil(run.doc);
    const auto first = i;
    for (const auto end = i + run.ntokens; i != end; ++i) {
      const auto& term = batch.terms[i];
      const auto take = [&](TokenPositions* part) {
        if (part) {
          part->Add(_dense ? _pos + (i - first) + 1 : batch.pos[i],
                    batch.offs_start[i], batch.offs_end[i]);
        } else {
          AddHit(batch.offs_start[i], batch.offs_end[i]);
        }
      };
      if (word_slots >> WordSlot(term) & 1) {
        if (const auto* parts = _words.Find(term)) {
          absl::c_for_each(*parts, take);
        }
      }
      for (auto& pattern : patterns) {
        if (pattern.Accepts(term)) {
          take(pattern.Part());
        }
      }
    }
    _pos += run.ntokens;
  }
}

void QueryMatcher::AddHit(uint32_t start, uint32_t end) {
  const irs::offsets::Range hit{start, end};
  if (_hits.size() == _row_begin || _hits.back() != hit) {
    _hits.push_back(hit);
  }
}

void QueryMatcher::WriteRowsUntil(uint32_t row) {
  while (_row != row) {
    WriteRow();
  }
}

void QueryMatcher::WriteRow() {
  for (const auto& match : _positional) {
    match->Append(_limit, _hits);
    match->Clear();
  }
  FinishRowOffsets(_hits, _row_begin, _limit);
  _rows[_row++] = {2 * _row_begin, 2 * (_hits.size() - _row_begin)};
  _row_begin = _hits.size();
  _pos = 0;
}

}  // namespace sdb::connector::highlight
