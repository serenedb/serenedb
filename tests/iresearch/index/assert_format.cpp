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

#include "assert_format.hpp"

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <iostream>
#include <iresearch/analysis/token_attributes.hpp>
#include <iresearch/analysis/token_sinks.hpp>
#include <iresearch/analysis/tokenizer.hpp>
#include <iresearch/common/serializer/memory_stream.hpp>
#include <iresearch/common/serializer/write_stream.hpp>
#include <iresearch/index/field_meta.hpp>
#include <iresearch/index/index_features.hpp>
#include <iresearch/index/norm.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/search/detail/term_iterator.hpp>
#include <iresearch/search/detail/term_predicate.hpp>
#include <iresearch/search/filters/boolean_filter.hpp>
#include <iresearch/search/filters/term_filter.hpp>
#include <iresearch/search/lead/make.hpp>
#include <iresearch/search/queries/term_state.hpp>
#include <iresearch/search/scorers/tfidf.hpp>
#include <iresearch/utils/bit_utils.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/type_limits.hpp>
#include <unordered_set>

#include "formats/column/test_cs_helpers.hpp"
#include "index_dir.hpp"
#include "postings_cursor.hpp"
#include "tests_shared.hpp"

namespace tests {

void AssertTerm(size_t segment_index, size_t field_index, size_t term_index,
                const irs::TermIterator& expected_term,
                const irs::TermIterator& actual_term,
                irs::IndexFeatures requested_features);

namespace {

bool MemcmpLess(const irs::byte_type* lhs, size_t lhs_size,
                const irs::byte_type* rhs, size_t rhs_size) noexcept {
  SDB_ASSERT(lhs && rhs);
  const size_t size = std::min(lhs_size, rhs_size);
  const auto res = ::memcmp(lhs, rhs, size);
  if (0 == res) {
    return lhs_size < rhs_size;
  }
  return res < 0;
}

}  // namespace

void Posting::insert(uint32_t pos) {
  _positions.emplace(pos, std::numeric_limits<uint32_t>::max(),
                     std::numeric_limits<uint32_t>::max(), irs::bytes_view{});
}

void Posting::insert(uint32_t pos, uint32_t offs_start, bool has_offs,
                     uint32_t tok_offs_start, uint32_t tok_offs_end) {
  uint32_t start = std::numeric_limits<uint32_t>::max();
  uint32_t end = std::numeric_limits<uint32_t>::max();
  if (has_offs) {
    start = offs_start + tok_offs_start;
    end = offs_start + tok_offs_end;
  }

  _positions.emplace(pos, start, end, irs::bytes_view{});
}

Posting& Term::insert(irs::doc_id_t id) {
  return const_cast<Posting&>(*postings.emplace(id).first);
}

Term::Term(irs::bytes_view data) : value(data) {}

bool Term::operator<(const Term& rhs) const {
  return MemcmpLess(value.c_str(), value.size(), rhs.value.c_str(),
                    rhs.value.size());
}

Field::Field(irs::field_id id, irs::IndexFeatures index_features)
  : FieldMeta(id, index_features), stats{} {}

Field::Field(irs::field_id id, irs::DictRef dict,
             irs::IndexFeatures index_features)
  : FieldMeta(id, index_features), stats{}, dict{dict} {}

Term& Field::insert(irs::bytes_view t) {
  auto res = terms.emplace(t);
  return const_cast<Term&>(*res.first);
}

Term* Field::find(irs::bytes_view t) {
  auto it = terms.find(Term{t});
  return terms.end() == it ? nullptr : const_cast<Term*>(&*it);
}

size_t Field::remove(irs::bytes_view t) { return terms.erase(Term{t}); }

irs::bytes_view Field::min() const {
  EXPECT_FALSE(terms.empty());
  return std::begin(terms)->value;
}

irs::bytes_view Field::max() const {
  EXPECT_FALSE(terms.empty());
  return std::rbegin(terms)->value;
}

uint64_t Field::total_freq() const {
  uint64_t value = 0;
  for (auto& term : terms) {
    for (auto& post : term.postings) {
      const auto sum = value + post.positions().size();
      EXPECT_GE(sum, value);
      EXPECT_GE(sum, post.positions().size());
      value += post.positions().size();
    }
  }

  return value;
}

uint64_t Field::total_doc_freq() const {
  uint64_t value = 0;
  for (auto& term : terms) {
    value += term.postings.size();
  }
  return value;
}

void ColumnValues::insert(irs::doc_id_t key, irs::bytes_view value) {
  ASSERT_TRUE(irs::doc_limits::valid(key));
  ASSERT_TRUE(!irs::doc_limits::eof(key));

  const auto res = _values.emplace(key, value);

  if (!res.second) {
    res.first->second.append(value.data(), value.size());
  }
}

void IndexSegment::compute_features() {}

void IndexSegment::insert_sorted(const Ifield* f) {
  if (f) {
    duckdb::MemoryStream out;
    if (f->Write(out)) {
      _buf = irs::bytes_view{out.GetData(), out.GetPosition()};
      _sort.emplace_back(std::move(_buf), doc(), _empty_count);
      _empty_count = 0;
    } else {
      ++_empty_count;
    }
  } else {
    ++_empty_count;
  }
}

void IndexSegment::insert_stored(const Ifield& f) {
  duckdb::MemoryStream out;
  if (!f.Write(out)) {
    return;
  }
  _buf = irs::bytes_view{out.GetData(), out.GetPosition()};

  const size_t id = _columns.size();
  EXPECT_LE(id, std::numeric_limits<irs::field_id>::max());

  auto res = _named_columns.emplace(f.Name(), nullptr);

  if (res.second) {
    res.first->second = &_columns.emplace_back(std::string{f.Name()}, id);
  }

  auto* column = res.first->second;
  ASSERT_NE(nullptr, column);
  EXPECT_LT(column->id(), _columns.size());
  column->insert(doc(), _buf);
}

void IndexSegment::insert_indexed(const Ifield& f) {
  EXPECT_TRUE(irs::field_limits::valid(f.Id()))
    << "insert_indexed: field must have a catalog-allocated id, not "
       "field_limits::invalid()";
  const auto block_terms = f.BlockTerms();
  if (block_terms && block_terms->empty()) {
    return;
  }
  const auto requested_features = f.GetIndexFeatures();
  const auto features = requested_features & (~irs::IndexFeatures::Offs);

  const auto res = _fields.emplace(f.Id(), Field{f.Id(), f.Dict(), features});

  Field& field = res.first->second;

  if (res.second) {
    _id_to_field.emplace_back(&field);

    if (irs::IsSubsetOf(irs::IndexFeatures::Norm, requested_features)) {
      const size_t id = _columns.size();
      EXPECT_LE(id, std::numeric_limits<irs::field_id>::max());
      _columns.emplace_back(irs::field_id{id});
      field.feature_infos.emplace_back(Field::FeatureInfo{irs::field_id{id}});
      field.norm = irs::field_id{id};
    }
  }

  _doc_fields.insert(&field);

  if (block_terms) {
    const auto doc_id = doc();
    uint32_t inc_value = 1;
    for (const auto& block_term : *block_terms) {
      tests::Term& trm = field.insert(block_term);
      if (trm.postings.empty() ||
          std::prev(std::end(trm.postings))->id() != doc_id) {
        ++field.stats.num_unique;
      }
      tests::Posting& pst = trm.insert(doc_id);
      field.stats.pos += inc_value;
      field.stats.num_overlap += static_cast<uint32_t>(0 == inc_value);
      ++field.stats.len;
      pst.insert(field.stats.pos);
      field.stats.max_term_freq =
        std::max(field.stats.max_term_freq,
                 static_cast<decltype(field.stats.max_term_freq)>(
                   pst.positions().size()));
      inc_value = 0;
    }
    field.docs.emplace(doc_id);
    return;
  }

  auto& analyzer = f.GetTokens();

  const bool has_offs = analyzer.Traits().offsets;
  if (irs::IndexFeatures::Offs ==
        (requested_features & irs::IndexFeatures::Offs) &&
      has_offs) {
    field.index_features |= irs::IndexFeatures::Offs;
  }

  const auto doc_id = doc();

  irs::ValueAnalyzer value_analyzer;
  irs::ValueTokens<irs::TokenLayout::TermsPosOffs> tokens{analyzer.Traits()};
  const auto fv = f.Value();
  value_analyzer.Analyze(
    analyzer, duckdb::string_t{fv.data(), static_cast<uint32_t>(fv.size())},
    tokens);

  const auto terms = tokens.terms();
  const auto positions = tokens.pos();
  const auto offs_start = tokens.offs_start();
  const auto offs_end = tokens.offs_end();
  uint32_t prev_pos = 0;
  uint32_t last_offs_end = 0;
  for (size_t i = 0; i < terms.size(); ++i) {
    tests::Term& trm = field.insert(terms[i].AsBytesView());

    if (trm.postings.empty() ||
        std::prev(std::end(trm.postings))->id() != doc_id) {
      ++field.stats.num_unique;
    }

    tests::Posting& pst = trm.insert(doc_id);
    const uint32_t pos = positions[i];
    const uint32_t start = offs_start.empty() ? 0 : offs_start[i];
    const uint32_t end = offs_end.empty() ? 0 : offs_end[i];
    const uint32_t inc = pos - prev_pos;
    prev_pos = pos;
    field.stats.pos += inc;
    field.stats.num_overlap += static_cast<uint32_t>(0 == inc);
    ++field.stats.len;
    pst.insert(field.stats.pos, field.stats.offs, has_offs, start, end);
    field.stats.max_term_freq = std::max(
      field.stats.max_term_freq,
      static_cast<decltype(field.stats.max_term_freq)>(pst.positions().size()));

    last_offs_end = end;
  }

  if (!terms.empty()) {
    field.docs.emplace(doc_id);
  }

  if (has_offs) {
    field.stats.offs += last_offs_end;
  }
}

class PostingsImpl : public irs::TermPostings {
 public:
  PostingsImpl(irs::IndexFeatures features, const tests::Term& data)
    : _data{data},
      _has_freq{irs::IsSubsetOf(irs::IndexFeatures::Freq, features)},
      _docs{data.postings.begin()},
      _pos_doc{data.postings.begin()} {
    if (_pos_doc != _data.postings.end()) {
      _pos = _pos_doc->positions().begin();
    }
  }

  uint32_t NextDocs(irs::doc_id_t* docs, uint32_t* freqs) final {
    uint32_t n = 0;
    for (; n != irs::doc_limits::kBlockSize && _docs != _data.postings.end();
         ++n, ++_docs) {
      docs[n] = _docs->id();
      if (_has_freq) {
        freqs[n] = static_cast<uint32_t>(_docs->positions().size());
      }
    }
    return n;
  }

  void NextPositions(uint32_t* pos, uint32_t* offs_start, uint32_t* offs_len,
                     uint32_t n) final {
    for (uint32_t i = 0; i != n; ++i, ++_pos) {
      while (_pos == _pos_doc->positions().end()) {
        ++_pos_doc;
        _pos = _pos_doc->positions().begin();
        _last_pos = 0;
        _last_start = 0;
      }
      pos[i] = _pos->pos - _last_pos;
      _last_pos = _pos->pos;
      if (offs_start != nullptr) {
        offs_start[i] = _pos->start - _last_start;
        offs_len[i] = _pos->end - _pos->start;
        _last_start = _pos->start;
      }
    }
  }

 private:
  const tests::Term& _data;
  bool _has_freq;
  std::set<Posting>::const_iterator _docs;
  std::set<Posting>::const_iterator _pos_doc;
  std::set<Posting::Position>::const_iterator _pos;
  uint32_t _last_pos = 0;
  uint32_t _last_start = 0;
};

class TermIterator : public irs::SeekTermIterator {
 public:
  explicit TermIterator(const tests::Field& data) noexcept : _data(data) {
    _next = _data.terms.begin();
  }

  irs::Attribute* GetMutable(irs::TypeInfo::type_id type) noexcept final {
    return type == irs::Type<irs::TermAttr>::id() ? &_value : nullptr;
  }

  irs::bytes_view value() const noexcept final { return _value.value; }

  bool next() final {
    if (_next == _data.terms.end()) {
      Unposition();
      return false;
    }

    _prev = _next;
    ++_next;
    Position();
    return true;
  }

  bool seek(irs::bytes_view value) final {
    auto it = _data.terms.find(Term{value});

    if (it == _data.terms.end()) {
      _prev = _next = it;
      Unposition();
      return false;
    }

    _prev = it;
    _next = ++it;
    Position();
    return true;
  }

  irs::SeekResult seek_ge(irs::bytes_view value) final {
    auto it = _data.terms.lower_bound(Term{value});
    if (it == _data.terms.end()) {
      _prev = _next = it;
      Unposition();
      return irs::SeekResult::End;
    }

    _prev = it;
    _next = ++it;
    Position();
    return this->value() == value ? irs::SeekResult::Found
                                  : irs::SeekResult::NotFound;
  }

  const irs::PostingMeta& cookie() const final { return _meta; }

  irs::PostingPositions positions() const final { return {}; }

 private:
  void Position() {
    _value.value = _prev->value;
    _meta.docs_count = _prev->docs_count();
  }

  void Unposition() {
    _value.value = {};
    _meta.clear();
  }

  const tests::Field& _data;
  std::set<tests::Term>::const_iterator _prev;
  std::set<tests::Term>::const_iterator _next;
  irs::TermAttr _value;
  irs::PostingMeta _meta;
};

irs::SeekTermIterator::ptr Field::iterator() const {
  return std::make_unique<TermIterator>(*this);
}

irs::TermPostings::ptr Field::postings(irs::bytes_view term,
                                       irs::IndexFeatures features) const {
  const auto it = terms.find(Term{term});
  SDB_ASSERT(it != terms.end());
  return std::make_unique<PostingsImpl>(index_features & features, *it);
}

template<typename PostingsFactory>
void AssertDocs(irs::IndexFeatures features,
                irs::TermPostings::ptr expected_postings,
                PostingsFactory&& factory) {
  ASSERT_NE(nullptr, expected_postings);

  auto actual_postings = factory();
  ASSERT_NE(nullptr, actual_postings);

  auto expected_docs = Docs(std::move(expected_postings), features);
  auto actual_docs = Docs(std::move(actual_postings), features);

  ASSERT_TRUE(!irs::doc_limits::valid(expected_docs->Value()));
  ASSERT_TRUE(!irs::doc_limits::valid(actual_docs->Value()));

  const bool has_freq =
    irs::IndexFeatures::None != (features & irs::IndexFeatures::Freq);

  size_t doc_index = 0;
  while (!irs::doc_limits::eof(expected_docs->Next())) {
    SCOPED_TRACE(absl::StrCat("doc_index=", doc_index++));
    const auto expected_doc = expected_docs->Value();

    ASSERT_TRUE(!irs::doc_limits::eof(actual_docs->Next()));
    ASSERT_EQ(expected_doc, actual_docs->Value());

    if (!has_freq) {
      continue;
    }
    ASSERT_EQ(expected_docs->GetFreq(), actual_docs->GetFreq());

    auto* expected_pos = expected_docs->Positions();
    auto* actual_pos = actual_docs->Positions();
    ASSERT_EQ(!expected_pos, !actual_pos);

    if (!expected_pos) {
      continue;
    }

    auto* expected_offs = irs::get<irs::OffsAttr>(*expected_pos);
    auto* actual_offs = irs::get<irs::OffsAttr>(*actual_pos);
    ASSERT_EQ(!expected_offs, !actual_offs);

    auto* expected_pay = irs::get<irs::PayAttr>(*expected_pos);
    auto* actual_pay = irs::get<irs::PayAttr>(*actual_pos);
    ASSERT_EQ(!expected_pay, !actual_pay);

    ASSERT_TRUE(!irs::pos_limits::valid(expected_pos->value()));
    ASSERT_TRUE(!irs::pos_limits::valid(actual_pos->value()));
    size_t pos_index = 0;
    for (; expected_pos->next();) {
      SCOPED_TRACE(absl::StrCat("pos_index=", pos_index++));
      ASSERT_TRUE(actual_pos->next());
      ASSERT_EQ(expected_pos->value(), actual_pos->value());

      if (expected_offs) {
        ASSERT_EQ(expected_offs->start, actual_offs->start);
        ASSERT_EQ(expected_offs->end, actual_offs->end);
      }

      if (expected_pay) {
        ASSERT_EQ(expected_pay->value, actual_pay->value);
      }
    }
    ASSERT_FALSE(actual_pos->next());
    ASSERT_TRUE(irs::pos_limits::eof(expected_pos->value()));
    ASSERT_TRUE(irs::pos_limits::eof(actual_pos->value()));
  }

  ASSERT_TRUE(irs::doc_limits::eof(expected_docs->Value()));
  ASSERT_FALSE(!irs::doc_limits::eof(actual_docs->Next()));
  ASSERT_TRUE(irs::doc_limits::eof(actual_docs->Value()));
}

irs::lead::Node::ptr MakeLeadDocs(const irs::SegmentView& segment,
                                  const irs::TermReader& actual_terms,
                                  const irs::PostingMeta& actual_cookie) {
  const irs::detail::PostingClause posting{
    .state = irs::TermState{&actual_terms, actual_cookie}};
  return irs::lead::MakePostingDocs(posting, segment);
}

// A `lead::Node` answers documents and nothing else, so the frequencies and
// positions the postings above carry are not asked of it -- what a seeking
// plan owes is that it lands on the same documents a full walk does.
void AssertSeek(const irs::SegmentView& segment, const Field& expected_field,
                const irs::TermIterator& expected_term,
                const irs::TermReader& actual_terms,
                const irs::PostingMeta& actual_cookie,
                irs::IndexFeatures requested_features) {
  auto expected_postings =
    expected_field.postings(expected_term.value(), requested_features);
  ASSERT_NE(nullptr, expected_postings);
  auto expected_docs = Docs(std::move(expected_postings));

  auto seq_docs = MakeLeadDocs(segment, actual_terms, actual_cookie);
  ASSERT_NE(nullptr, seq_docs);

  auto seek_docs = MakeLeadDocs(segment, actual_terms, actual_cookie);
  ASSERT_NE(nullptr, seek_docs);

  ASSERT_TRUE(!irs::doc_limits::valid(expected_docs->Value()));

  size_t doc_index = 0;
  while (!irs::doc_limits::eof(expected_docs->Next())) {
    SCOPED_TRACE(absl::StrCat("doc_index=", doc_index++));
    const auto expected_doc = expected_docs->Value();

    ASSERT_EQ(expected_doc, seq_docs->Next());
    ASSERT_EQ(expected_doc, seek_docs->Seek(expected_doc));
  }

  ASSERT_TRUE(irs::doc_limits::eof(expected_docs->Value()));
  ASSERT_TRUE(irs::doc_limits::eof(seq_docs->Next()));
  ASSERT_TRUE(irs::doc_limits::eof(seek_docs->Next()));
}

void AssertTerm(const Field& expected_field, irs::TermIterator& expected_term,
                const irs::TermReader& actual_field,
                irs::TermIterator& actual_term,
                irs::IndexFeatures requested_features) {
  ASSERT_EQ(expected_term.value(), actual_term.value());

  ASSERT_EQ(expected_term.cookie().docs_count, actual_term.cookie().docs_count);

  AssertDocs(requested_features,
             expected_field.postings(expected_term.value(), requested_features),
             [&] {
               return PostingsOf(actual_field, actual_term.cookie(),
                                 requested_features, actual_term.positions());
             });
}

irs::TermIterator::ptr ExpectedTerms(const Field& expected_field,
                                     const irs::RegexpAcceptor* acceptor) {
  irs::TermIterator::ptr terms = expected_field.iterator();
  if (!acceptor) {
    return terms;
  }
  return std::make_unique<irs::FilteredTermIterator>(
    std::move(terms), irs::MakeTermPredicate([acceptor](irs::bytes_view term) {
      return acceptor->Matches(term);
    }));
}

irs::SeekTermIterator::ptr ActualTerms(const irs::TermReader& actual_field,
                                       const irs::RegexpAcceptor* acceptor) {
  return acceptor ? actual_field.iterator(*acceptor) : actual_field.iterator();
}

void AssertTermsNext(const irs::SegmentView& segment,
                     const Field& expected_field,
                     const irs::TermReader& actual_field,
                     irs::IndexFeatures features,
                     const irs::RegexpAcceptor* acceptor) {
  irs::bytes_view actual_min{};
  irs::bytes_view actual_max{};
  irs::bstring actual_min_buf;
  irs::bstring actual_max_buf;
  size_t actual_size = 0;

  auto expected_term = ExpectedTerms(expected_field, acceptor);

  auto actual_term = ActualTerms(actual_field, acceptor);

  size_t term_index = 0;
  for (; expected_term->next(); ++actual_size) {
    SCOPED_TRACE(absl::StrCat("term_index=", term_index++));
    ASSERT_TRUE(actual_term->next());

    AssertTerm(expected_field, *expected_term, actual_field, *actual_term,
               features);
    AssertSeek(segment, expected_field, *expected_term, actual_field,
               actual_term->cookie(), features);

    if (irs::IsNull(actual_min)) {
      actual_min_buf = actual_term->value();
      actual_min = actual_min_buf;
    }

    actual_max_buf = actual_term->value();
    actual_max = actual_max_buf;
  }

  if (!acceptor) {
    ASSERT_EQ(expected_field.terms.size(), actual_size);
    ASSERT_EQ((expected_field.min)(), actual_min);
    ASSERT_EQ((expected_field.max)(), actual_max);
  }
}

void AssertTermsSeek(const Field& expected_field,
                     const irs::TermReader& actual_field,
                     irs::IndexFeatures features,
                     const irs::RegexpAcceptor* acceptor,
                     size_t lookahead = 10) {
  auto expected_term = ExpectedTerms(expected_field, acceptor);

  auto actual_term_with_state = ActualTerms(actual_field, acceptor);
  ASSERT_NE(nullptr, actual_term_with_state);

  auto actual_term_with_state_random_only = actual_field.iterator();
  ASSERT_NE(nullptr, actual_term_with_state_random_only);

  size_t term_index = 0;
  for (; expected_term->next();) {
    SCOPED_TRACE(absl::StrCat("term_index=", term_index));
    {
      ASSERT_TRUE(actual_term_with_state->seek(expected_term->value()));
      AssertTerm(expected_field, *expected_term, actual_field,
                 *actual_term_with_state, features);
    }

    {
      auto actual_term = actual_field.iterator();
      ASSERT_TRUE(actual_term->seek(expected_term->value()));

      AssertTerm(expected_field, *expected_term, actual_field, *actual_term,
                 features);
    }

    {
      ASSERT_TRUE(
        actual_term_with_state_random_only->seek(expected_term->value()));

      AssertTerm(expected_field, *expected_term, actual_field,
                 *actual_term_with_state_random_only, features);
    }

    irs::PostingMeta cookie;
    {
      auto actual_term = actual_field.iterator();
      ASSERT_TRUE(actual_term->seek(expected_term->value()));
      AssertTerm(expected_field, *expected_term, actual_field, *actual_term,
                 features);
      cookie = actual_term->cookie();

      {
        auto copy_expected_term =
          std::make_unique<TermIterator>(expected_field);

        ASSERT_TRUE(copy_expected_term->seek(expected_term->value()));
        ASSERT_EQ(expected_term->value(), copy_expected_term->value());
        for (size_t i = 0; i < lookahead; ++i) {
          const bool copy_expected_next = copy_expected_term->next();
          const bool actual_next = actual_term->next();
          ASSERT_EQ(copy_expected_next, actual_next);
          if (!copy_expected_next) {
            break;
          }
          AssertTerm(expected_field, *copy_expected_term, actual_field,
                     *actual_term, features);
        }
      }

      ASSERT_TRUE(actual_term->seek(expected_term->value()));
      AssertTerm(expected_field, *expected_term, actual_field, *actual_term,
                 features);
    }

    {
      auto actual_term = actual_field.iterator();
      ASSERT_EQ(irs::SeekResult::Found,
                actual_term->seek_ge(expected_term->value()));
      AssertTerm(expected_field, *expected_term, actual_field, *actual_term,
                 features);

      {
        auto copy_expected_term =
          std::make_unique<TermIterator>(expected_field);
        ASSERT_TRUE(copy_expected_term->seek(expected_term->value()));
        ASSERT_EQ(expected_term->value(), copy_expected_term->value());
        for (size_t i = 0; i < lookahead; ++i) {
          const bool copy_expected_next = copy_expected_term->next();
          const bool actual_next = actual_term->next();
          ASSERT_EQ(copy_expected_next, actual_next);
          if (!copy_expected_next) {
            break;
          }
          AssertTerm(expected_field, *copy_expected_term, actual_field,
                     *actual_term, features);
        }
      }

      ASSERT_TRUE(actual_term->seek(expected_term->value()));
      AssertTerm(expected_field, *expected_term, actual_field, *actual_term,
                 features);
    }

    {
      auto actual_term = actual_field.iterator();

      ASSERT_TRUE(actual_term->seek(expected_term->value()));
      AssertTerm(expected_field, *expected_term, actual_field, *actual_term,
                 features);

      ASSERT_TRUE(actual_term->seek(expected_term->value()));
      AssertTerm(expected_field, *expected_term, actual_field, *actual_term,
                 features);

      ASSERT_EQ(irs::SeekResult::Found,
                actual_term->seek_ge(expected_term->value()));
      AssertTerm(expected_field, *expected_term, actual_field, *actual_term,
                 features);
    }
  }
}

void AssertIndex(std::span<const irs::SegmentView> actual_index,
                 const index_t& expected_index, irs::IndexFeatures features,
                 size_t skip, const irs::RegexpAcceptor* acceptor) {
  ASSERT_EQ(expected_index.size(), actual_index.size());
  size_t i = 0;
  size_t segment_index = 0;
  for (auto& actual_segment : actual_index) {
    SCOPED_TRACE(absl::StrCat("segment_index=", segment_index++));
    if (skip) {
      ++i;
      --skip;
      continue;
    }

    const tests::IndexSegment& expected_segment = expected_index[i];

    auto& expected_fields = expected_segment.fields();
    auto expected_field = expected_fields.begin();

    auto actual_field_ids = actual_segment.FieldIds();
    size_t field_index = 0;
    auto actual_id_it = actual_field_ids.begin();
    for (; actual_id_it != actual_field_ids.end();
         ++actual_id_it, ++expected_field) {
      SCOPED_TRACE(absl::StrCat("field_index=", field_index++));
      ASSERT_NE(expected_fields.end(), expected_field);
      ASSERT_EQ(expected_field->second.id, *actual_id_it);

      const auto* actual_terms =
        actual_segment.Field(*actual_id_it, expected_field->second.dict);
      ASSERT_NE(nullptr, actual_terms);
      ASSERT_EQ(expected_field->second.id, actual_terms->meta().id);
      ASSERT_EQ(expected_field->second.index_features,
                actual_terms->meta().index_features);

      ASSERT_EQ((expected_field->second.min)(), (actual_terms->min)());
      ASSERT_EQ((expected_field->second.max)(), (actual_terms->max)());
      ASSERT_EQ(expected_field->second.terms.size(), actual_terms->size());
      ASSERT_EQ(expected_field->second.docs.size(), actual_terms->docs_count());

      const irs::FieldMeta& expected_meta = expected_field->second;
      const irs::FieldMeta& actual_meta = actual_terms->meta();
      ASSERT_EQ(expected_meta.id, actual_meta.id);
      ASSERT_EQ(expected_meta.index_features, actual_meta.index_features);
      ASSERT_EQ(irs::field_limits::valid(expected_meta.norm),
                irs::field_limits::valid(actual_meta.norm));
      ASSERT_EQ(
        irs::IsSubsetOf(irs::IndexFeatures::Norm, expected_meta.index_features),
        irs::field_limits::valid(expected_meta.norm));
      ASSERT_EQ(
        irs::IsSubsetOf(irs::IndexFeatures::Norm, actual_meta.index_features),
        irs::field_limits::valid(actual_meta.norm));

      auto* actual_freq = irs::get<irs::FreqAttr>(*actual_terms);
      if (expected_field->second.dict.member != irs::DictMember::Strings) {
        ASSERT_EQ(nullptr, actual_freq);
      } else if (irs::IndexFeatures::None !=
                 (expected_field->second.index_features &
                  irs::IndexFeatures::Freq)) {
        ASSERT_NE(nullptr, actual_freq);
        ASSERT_EQ(expected_field->second.total_freq(), actual_freq->value);
      } else {
        ASSERT_NE(nullptr, actual_freq);
        ASSERT_EQ(expected_field->second.total_doc_freq(), actual_freq->value);
      }

      const auto field_features =
        expected_field->second.index_features & features;
      AssertTermsNext(actual_segment, expected_field->second, *actual_terms,
                      field_features, acceptor);
      AssertTermsSeek(expected_field->second, *actual_terms, field_features,
                      acceptor);
    }
    ASSERT_EQ(actual_field_ids.end(), actual_id_it);

    ++i;
    ASSERT_EQ(expected_fields.end(), expected_field);
  }
}

void AssertIndex(const IndexDir& dir, const index_t& expected_index,
                 irs::IndexFeatures features, size_t skip,
                 const irs::RegexpAcceptor* acceptor) {
  AssertIndex(dir.Read(), expected_index, features, skip, acceptor);
}

}  // namespace tests
