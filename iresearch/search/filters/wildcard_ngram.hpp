////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2014-2024 ArangoDB GmbH, Cologne, Germany
/// Copyright 2004-2014 triAGENS GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Valery Mironov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <cstddef>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "iresearch/formats/column/reader.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/search/filters/phrase.hpp"
#include "iresearch/search/queries/builder_impl.hpp"
#include "iresearch/utils/automaton/regexp_ngram.hpp"
#include "iresearch/utils/automaton/regexp_pattern.hpp"
#include "iresearch/utils/bits/bytes_io.hpp"
#include "iresearch/utils/string/string.hpp"
#include "re2/re2.h"

namespace irs {
namespace analysis {

class WildcardTokenizer;

}  // namespace analysis

bool MatchStoredTerms(const re2::RE2& matcher, bytes_view terms);

std::unique_ptr<const re2::RE2> OwnedFullMatcher(const re2::RE2& shared);

class WildcardNGramVerifier {
 public:
  WildcardNGramVerifier(std::shared_ptr<const re2::RE2> matcher,
                        const ColumnReader& stored_field,
                        const SegmentReader& col_reader)
    : _matcher{std::move(matcher)},
      _owned{OwnedFullMatcher(*_matcher)},
      _cursor{col_reader, stored_field} {}

  bool Check(doc_id_t doc) { return Matches(_cursor.FetchDoc(doc)); }

  void Check(std::span<const doc_id_t> docs, auto& matched) {
    _cursor.FetchDocs(docs);
    for (size_t i = 0; i < docs.size(); ++i) {
      matched[i] = Matches(_cursor.Fetched(i));
    }
  }

 private:
  bool Matches(bytes_view terms) const {
    return MatchStoredTerms(_owned ? *_owned : *_matcher, terms);
  }

  std::shared_ptr<const re2::RE2> _matcher;
  std::unique_ptr<const re2::RE2> _owned;
  ColumnReader::BlobPointReader _cursor;
};

class WildcardNGramQuery : public QueryBuilderImpl<WildcardNGramQuery> {
 public:
  WildcardNGramQuery(const SegmentView& segment,
                     std::shared_ptr<const re2::RE2> matcher,
                     QueryBuilder::ptr&& approx, field_id store_field_id,
                     score_t boost)
    : QueryBuilderImpl{segment, approx->EstimateMax(), QueryKind::Other},
      _boost{boost},
      _matcher{std::move(matcher)},
      _approx{std::move(approx)},
      _store_field_id{store_field_id} {
    SDB_ASSERT(_matcher);
    SDB_ASSERT(_approx);
    SDB_ASSERT(!QueryBuilder::IsEmpty(*_approx));
  }

  struct Recipe {
    std::shared_ptr<const re2::RE2> matcher;
    const ColumnReader* column = nullptr;
    const SegmentReader* col_reader = nullptr;

    WildcardNGramVerifier Make() const {
      return WildcardNGramVerifier{matcher, *column, *col_reader};
    }
  };

  const QueryBuilder& NGrams() const noexcept { return *_approx; }

  Recipe MakeRecipe() const {
    SDB_ASSERT(irs::field_limits::valid(_store_field_id));
    const auto* column = _segment.Column(_store_field_id);
    SDB_ASSERT(column);
    return Recipe{_matcher, column, &_segment.Base().Reader()};
  }

  void Visit(PreparedStateVisitor&, score_t) const final {}

  score_t Boost() const noexcept final { return _boost; }

 private:
  score_t _boost;
  std::shared_ptr<const re2::RE2> _matcher;
  QueryBuilder::ptr _approx;
  field_id _store_field_id;
};

extern template class QueryBuilderImpl<WildcardNGramQuery>;

class ByWildcardNGram;

// `grams` holds the n-grams of every `Literal` of `query`, in depth-first
// order. A pattern RE2 rejects gets a `None` query and no matcher.
struct ByWildcardNGramOptions {
  using FilterType = ByWildcardNGram;

  bstring pattern;
  RegexpSyntax syntax{RegexpSyntax::Perl};
  bool has_pos{false};
  bool bytes{false};
  GramQuery query;
  std::vector<ByPhraseOptions> grams;
  std::shared_ptr<const re2::RE2> matcher;
  field_id store_field_id{irs::field_limits::invalid()};

  bool operator==(const ByWildcardNGramOptions& other) const noexcept {
    return pattern == other.pattern && syntax == other.syntax &&
           has_pos == other.has_pos && bytes == other.bytes &&
           store_field_id == other.store_field_id && query == other.query;
  }

  ByWildcardNGramOptions() noexcept = default;
  ByWildcardNGramOptions(ByWildcardNGramOptions&&) noexcept = default;
  ByWildcardNGramOptions& operator=(ByWildcardNGramOptions&&) noexcept =
    default;

  ByWildcardNGramOptions(std::string_view like,
                         analysis::WildcardTokenizer& analyzer,
                         bool has_positions, bool bytes = false);
  ByWildcardNGramOptions(bytes_view regexp, RegexpSyntax regexp_syntax,
                         analysis::WildcardTokenizer& analyzer,
                         bool has_positions, bool bytes = false);
};

class ByWildcardNGram final : public FilterWithField<ByWildcardNGramOptions> {
 public:
  QueryBuilder::ptr PrepareSegment(const SegmentView& segment,
                                   const PrepareContext& ctx) const final;

  PrepareCollector::ptr MakeCollectorImpl(const Scorer* scorer,
                                          StatsArena& stats,
                                          uint32_t) const final {
    return std::make_unique<AllCollector>(scorer, stats);
  }
};

}  // namespace irs
