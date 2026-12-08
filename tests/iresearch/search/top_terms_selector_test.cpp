////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2020 ArangoDB GmbH, Cologne, Germany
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
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#include <absl/algorithm/container.h>

#include <cstdint>
#include <duckdb/common/exception.hpp>
#include <iresearch/formats/empty_term_reader.hpp>
#include <iresearch/index/field_meta.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/search/detail/collectors.hpp>
#include <iresearch/search/detail/top_terms_selector.hpp>
#include <iresearch/search/filters/filter.hpp>
#include <iresearch/search/queries/multiterm_query.hpp>
#include <iresearch/search/scorers/scorer.hpp>
#include <iresearch/utils/arena_allocator.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/memory.hpp>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "index_dir.hpp"
#include "tests_shared.hpp"

namespace {

struct TestPostingMeta : irs::PostingMeta {
  TestPostingMeta(uint32_t docs_count = 0, uint32_t freq = 0) noexcept {
    this->docs_count = docs_count;
    this->freq = freq;
  }
};

class TestSeekTermIterator : public irs::SeekTermIterator {
 public:
  typedef const std::pair<std::string_view, TestPostingMeta>* IteratorType;

  TestSeekTermIterator(IteratorType begin, IteratorType end)
    : _begin(begin), _end(end), _cookie_ptr(begin) {}

  irs::SeekResult seek_ge(irs::bytes_view) final {
    return irs::SeekResult::NotFound;
  }

  bool seek(irs::bytes_view) final { return false; }

  const irs::PostingMeta& cookie() const final { return _meta; }

  irs::Attribute* GetMutable(irs::TypeInfo::type_id type) noexcept final {
    return type == irs::Type<irs::TermAttr>::id() ? &_value : nullptr;
  }

  bool next() noexcept final {
    if (_begin == _end) {
      return false;
    }

    _value.value = irs::ViewCast<irs::byte_type>(_begin->first);
    _cookie_ptr = _begin;
    _meta = _begin->second;
    // Two terms of one segment can carry identical counts (`D` and `J` below
    // are both {5,5}), so a meta alone does not say *which* term the selector
    // picked. Stamping the entry's identity into a field nothing else reads
    // keeps that assertion, which the pointer-valued cookie used to give.
    _meta.doc_start = reinterpret_cast<uintptr_t>(_begin);
    ++_begin;
    return true;
  }

  irs::bytes_view value() const noexcept final { return _value.value; }

  irs::TermPostings& postings(irs::IndexFeatures /*features*/) final {
    return irs::TermPostings::empty();
  }

  struct SeekPtr {
    explicit SeekPtr(IteratorType ptr) noexcept : ptr(ptr) {}

    IteratorType ptr;
  };

 private:
  TestPostingMeta _meta;
  irs::TermAttr _value;
  IteratorType _begin;
  IteratorType _end;
  IteratorType _cookie_ptr;
};

struct State {
  struct SegmentState {
    const irs::TermReader* field;
    uint32_t docs_count;
    std::vector<const std::pair<std::string_view, TestPostingMeta>*> cookies;
  };

  std::map<const irs::SegmentView*, SegmentState> segments;
};

struct StateVisitor {
  void operator()(const irs::SegmentView& segment, const irs::TermReader& field,
                  uint32_t docs) const {
    auto it = expected_state.segments.find(&segment);
    ASSERT_NE(it, expected_state.segments.end());
    ASSERT_EQ(it->second.field, &field);
    ASSERT_EQ(it->second.docs_count, docs);
    expected_cookie = it->second.cookies.begin();
  }

  // A cookie is a value now, so the collected term carries its counts -- and
  // the identity the iterator stamped, which is what pins *which* term the
  // selector picked rather than merely one with the same counts.
  void operator()(irs::PostingMeta& cookie) const {
    ASSERT_EQ((*expected_cookie)->second.docs_count, cookie.docs_count);
    ASSERT_EQ((*expected_cookie)->second.freq, cookie.freq);
    ASSERT_EQ(reinterpret_cast<uintptr_t>(*expected_cookie), cookie.doc_start);

    ++expected_cookie;
  }

  mutable decltype(State::SegmentState::cookies)::const_iterator
    expected_cookie;
  const struct State& expected_state;
};

using SelectedState = irs::TopTermState<irs::byte_type>;
using CollectorType = irs::TopTermsSelector<SelectedState>;

}  // namespace

TEST(TopTermsSelector_test, test_top_k) {
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  CollectorType collector(5, arena);

  // segment 0
  irs::EmptyTermReader term_reader0(42);
  EXPECT_FALSE(term_reader0.CoverRange(
    {}, {}, [](irs::bytes_view, const irs::PostingMeta&) { return true; },
    TestAccount()));
  tests::EmptySegment segment0(100);
  const std::pair<std::string_view, TestPostingMeta> term_s0[]{
    {"A", {3, 3}}, {"C", {15, 15}}, {"E", {2, 2}}, {"G", {5, 5}}, {"I", {1, 1}},
  };

  {
    TestSeekTermIterator it(std::begin(term_s0), std::end(term_s0));
    collector.Prepare(segment0, term_reader0, it);

    while (it.next()) {
      collector.Visit(it.value().front());
    }
  }

  // segment 1
  irs::EmptyTermReader term_reader1(42);
  tests::EmptySegment segment1(100);
  const std::pair<std::string_view, TestPostingMeta> term_s1[]{
    {"B", {3, 3}}, {"D", {5, 5}}, {"F", {2, 2}}, {"H", {15, 15}}, {"J", {5, 5}},
  };

  {
    TestSeekTermIterator it(std::begin(term_s1), std::end(term_s1));
    collector.Prepare(segment1, term_reader1, it);

    while (it.next()) {
      collector.Visit(it.value().front());
    }
  }

  // top-5 distinct terms by key (byte value): J, I, H, G, F
  std::map<char, State> expected_states{
    {'J', {{{&segment1, {&term_reader1, 5, {term_s1 + 4}}}}}},
    {'I', {{{&segment0, {&term_reader0, 1, {term_s0 + 4}}}}}},
    {'H', {{{&segment1, {&term_reader1, 15, {term_s1 + 3}}}}}},
    {'G', {{{&segment0, {&term_reader0, 5, {term_s0 + 3}}}}}},
    {'F', {{{&segment1, {&term_reader1, 2, {term_s1 + 2}}}}}},
  };

  auto visitor = [&expected_states](CollectorType::state_type& state) {
    auto it = expected_states.find(char(state.key));
    ASSERT_NE(it, expected_states.end());
    ASSERT_EQ(it->first, state.key);
    ASSERT_EQ(irs::bstring(1, irs::byte_type(it->first)),
              irs::bytes_view{state.term});

    ::StateVisitor state_visitor{{}, it->second};

    state.Visit(state_visitor);
  };

  collector.Visit(visitor);
}

TEST(TopTermsSelector_test, test_top_0) {
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  CollectorType collector(0, arena);

  // segment 0
  irs::EmptyTermReader term_reader0(42);
  tests::EmptySegment segment0(100);
  const std::pair<std::string_view, TestPostingMeta> term_s0[]{
    {"A", {3, 3}}, {"C", {15, 15}}, {"E", {2, 2}}, {"G", {5, 5}}, {"I", {1, 1}},
  };

  {
    TestSeekTermIterator it(std::begin(term_s0), std::end(term_s0));
    collector.Prepare(segment0, term_reader0, it);

    while (it.next()) {
      collector.Visit(it.value().front());
    }
  }

  // segment 1
  irs::EmptyTermReader term_reader1(42);
  tests::EmptySegment segment1(100);
  const std::pair<std::string_view, TestPostingMeta> term_s1[]{
    {"B", {3, 3}}, {"D", {5, 5}}, {"F", {2, 2}}, {"H", {15, 15}}, {"J", {5, 5}},
  };

  {
    TestSeekTermIterator it(std::begin(term_s1), std::end(term_s1));
    collector.Prepare(segment1, term_reader1, it);

    while (it.next()) {
      collector.Visit(it.value().front());
    }
  }

  // limit 0 behaves as limit 1: only the single highest-key term survives
  std::map<char, State> expected_states{
    {'J', {{{&segment1, {&term_reader1, 5, {term_s1 + 4}}}}}},
  };

  auto visitor = [&expected_states](CollectorType::state_type& state) {
    auto it = expected_states.find(char(state.key));
    ASSERT_NE(it, expected_states.end());
    ASSERT_EQ(it->first, state.key);
    ASSERT_EQ(irs::bstring(1, irs::byte_type(it->first)),
              irs::bytes_view{state.term});

    ::StateVisitor state_visitor{{}, it->second};

    state.Visit(state_visitor);
  };

  collector.Visit(visitor);
}

TEST(TopTermsSelector_test, charges_its_heap) {
  constexpr size_t kLimit = 4096;
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
    irs::ArenaAllocator arena{budget};
    CollectorType collector(kLimit, arena);
    EXPECT_LE(base + static_cast<int64_t>(2 * kLimit * sizeof(SelectedState)),
              TrackedMemory());
  }
  EXPECT_EQ(base, TrackedMemory());
}

TEST(TopTermsSelector_test, over_the_limit_throws) {
  const auto base = TrackedMemory();
  {
    irs::LocalBudget budget{TestAccount()};
    irs::ArenaAllocator arena{budget};
    MemoryLimit limit{size_t{16} << 20};
    EXPECT_THROW(CollectorType(size_t{1} << 30, arena),
                 duckdb::OutOfMemoryException);
  }
  EXPECT_EQ(base, TrackedMemory());
}

namespace {

template<typename Selector>
std::vector<std::pair<int, std::string>> Select(
  Selector& selector,
  std::span<const std::pair<std::string_view, TestPostingMeta>> terms,
  std::span<const int> keys) {
  irs::EmptyTermReader term_reader{42};
  tests::EmptySegment segment{100};
  TestSeekTermIterator it{terms.data(), terms.data() + terms.size()};
  selector.Prepare(segment, term_reader, it);
  for (size_t i = 0; it.next(); ++i) {
    selector.Visit(keys[i]);
  }
  std::vector<std::pair<int, std::string>> selected;
  selector.Visit([&](const irs::TopTerm<int>& term) {
    selected.emplace_back(term.key,
                          std::string{irs::ViewCast<char>(term.term)});
  });
  return selected;
}

}  // namespace

TEST(TopTermsSelector_test, reuses_evicted_slots) {
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  irs::TopTermsSelector<irs::TopTerm<int>> selector{2, arena};
  const std::pair<std::string_view, TestPostingMeta> terms[]{
    {"a", {}},
    {"a_term_longer_than_the_inline_bytes", {}},
    {"bb", {}},
    {"c", {}},
    {"another_term_longer_than_inline", {}},
    {"the_fifth_term_is_long_as_well", {}},
    {"e", {}},
  };
  constexpr int kKeys[]{0, 1, 2, 3, 4, 5, 6};
  auto selected = Select(selector, terms, kKeys);
  absl::c_sort(selected);
  EXPECT_EQ((std::vector<std::pair<int, std::string>>{
              {5, "the_fifth_term_is_long_as_well"},
              {6, "e"},
            }),
            selected);
}

TEST(TiedTermsSelector_test, keeps_every_tie_of_the_top_keys) {
  irs::ArenaAllocator arena{TestAlloc().Budget()};
  irs::TiedTermsSelector<irs::TopTerm<int>> selector{2, arena};
  const std::pair<std::string_view, TestPostingMeta> terms[]{
    {"a", {}}, {"b", {}}, {"c", {}},
    {"d", {}}, {"e", {}}, {"f_is_a_long_tied_term", {}},
    {"g", {}}, {"h", {}}, {"i_is_another_long_tied_term", {}},
  };
  constexpr int kKeys[]{1, 3, 2, 3, 1, 3, 3, 0, 3};
  EXPECT_EQ((std::vector<std::pair<int, std::string>>{
              {3, "b"},
              {3, "d"},
              {3, "f_is_a_long_tied_term"},
              {3, "g"},
              {3, "i_is_another_long_tied_term"},
            }),
            Select(selector, terms, kKeys));
}
