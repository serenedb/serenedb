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

#include "iresearch/search/detail/phrase_hits.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <optional>
#include <span>
#include <utility>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/formats/posting/common.hpp"
#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/search/detail/bitset_storage.hpp"
#include "iresearch/search/detail/fold_reach.hpp"
#include "iresearch/search/detail/phrase_match.hpp"
#include "iresearch/search/detail/phrase_of.hpp"
#include "iresearch/search/detail/posting_pos.hpp"
#include "iresearch/search/detail/resolve.hpp"
#include "iresearch/search/queries/phrase_query.hpp"
#include "iresearch/utils/bit_utils.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/parallel_for.hpp"

namespace irs::detail {
namespace {

struct Found {
  doc_id_t doc;
  PosAttr::value_t pos;
};

using FoundParts = std::vector<std::vector<Found>>;

IRS_FORCE_INLINE bool Has(const BitsetStorage& docs, uint32_t doc) noexcept {
  return CheckBit(docs.Words()[doc / kWindowBits], doc % kWindowBits);
}

BitsetStorage DocsOf(doc_id_t docs_count, const FoundParts& found) {
  BitsetStorage docs{docs_count};
  auto* const words = docs.Words();
  for (const auto& part : found) {
    for (const auto& one : part) {
      SetBit(words[one.doc / kWindowBits], one.doc % kWindowBits);
    }
  }
  return docs;
}

class DocNumbers {
 public:
  explicit DocNumbers(BitsetStorage&& docs)
    : _bits{std::move(docs)}, _before(_bits.WordCount() + 1) {
    uint32_t count = 0;
    for (uint32_t w = 0; w != _bits.WordCount(); ++w) {
      _before[w] = count;
      count += static_cast<uint32_t>(std::popcount(_bits.Words()[w]));
    }
    _before.back() = count;
    _docs.reserve(count + 1);
    for (uint32_t w = 0; w != _bits.WordCount(); ++w) {
      ForEachSetBit(_bits.Words()[w], [&](uint32_t bit) IRS_FORCE_INLINE {
        _docs.push_back(static_cast<doc_id_t>(w * kWindowBits + bit));
      });
    }
    _docs.push_back(doc_limits::kEOF);
  }

  const BitsetStorage& Bits() const noexcept { return _bits; }

  uint32_t Count() const noexcept {
    return static_cast<uint32_t>(_docs.size() - 1);
  }

  doc_id_t Doc(uint32_t number) const noexcept { return _docs[number]; }

  IRS_FORCE_INLINE doc_id_t NotBefore(uint32_t doc) const noexcept {
    return _docs[CountBefore(doc)];
  }

  IRS_FORCE_INLINE uint32_t CountBefore(uint32_t doc) const noexcept {
    const auto w = doc / kWindowBits;
    return _before[w] + static_cast<uint32_t>(
                          std::popcount(_bits.Words()[w] & ~HeadMask(doc)));
  }

 private:
  BitsetStorage _bits;
  ScratchVector<uint32_t> _before;
  ScratchVector<doc_id_t> _docs;
};

class WordPositions {
 public:
  WordPositions() = default;

  WordPositions(const FoundParts& found, const DocNumbers& numbers)
    : _starts(numbers.Count() + 2) {
    auto* const next = _starts.data() + 1;
    size_t count = 0;
    for (const auto& part : found) {
      count += part.size();
      for (const auto& one : part) {
        ++next[numbers.CountBefore(one.doc) + 1];
      }
    }
    _positions.resize(count);
    for (uint32_t i = 0; i != numbers.Count(); ++i) {
      next[i + 1] += next[i];
    }
    for (const auto& part : found) {
      for (const auto& one : part) {
        _positions[next[numbers.CountBefore(one.doc)]++] = one.pos;
      }
    }
    size_t size = 0;
    for (uint32_t i = 0; i != numbers.Count(); ++i) {
      const auto begin = _positions.begin() + _starts[i];
      const auto end = _positions.begin() + _starts[i + 1];
      if (!std::is_sorted(begin, end)) {
        std::sort(begin, end);
      }
      _starts[i] = size;
      auto last = pos_limits::invalid();
      for (auto it = begin; it != end; ++it) {
        const auto pos = *it;
        _positions[size] = pos;
        size += static_cast<size_t>(pos != last);
        last = pos;
      }
    }
    _starts[numbers.Count()] = size;
  }

  std::span<const PosAttr::value_t> Of(uint32_t number) const noexcept {
    return {_positions.data() + _starts[number],
            _positions.data() + _starts[number + 1]};
  }

 private:
  std::vector<size_t> _starts;
  ScratchVector<PosAttr::value_t> _positions;
};

class PositionCursor {
 public:
  void On(std::span<const PosAttr::value_t> positions) noexcept {
    _positions = positions;
    reset();
  }

  PosAttr::value_t value() const noexcept { return _value; }

  PosAttr::value_t seek(PosAttr::value_t target) noexcept {
    while (_value < target) {
      next();
    }
    return _value;
  }

  bool next() noexcept {
    if (_next == _positions.size()) {
      _value = pos_limits::eof();
      return false;
    }
    _value = _positions[_next++];
    return true;
  }

  void reset() noexcept {
    _next = 0;
    _value = pos_limits::invalid();
  }

  uint32_t DocFreq() const noexcept {
    return static_cast<uint32_t>(_positions.size());
  }

 private:
  std::span<const PosAttr::value_t> _positions;
  size_t _next = 0;
  PosAttr::value_t _value = pos_limits::invalid();
};

struct Reach {
  int64_t low;
  int64_t high;
};

Reach ReachOf(std::span<const TermInterval> intervals, uint32_t from,
              uint32_t to) noexcept {
  Reach reach{};
  for (auto i = std::min(from, to) + 1; i <= std::max(from, to); ++i) {
    reach.low += intervals[i].offs_min;
    reach.high += intervals[i].offs_max;
  }
  return from < to ? reach : Reach{.low = -reach.high, .high = -reach.low};
}

template<typename Leaf>
class ListReader {
 public:
  ListReader(const PhraseQuery& query, uint32_t word) noexcept
    : _state{query.state},
      _client{query.client},
      _begin{_state.offsets[word]},
      _end{_state.offsets[word + 1]} {}

  template<typename Keep>
  FoundParts All(Keep&& keep) const {
    return InParts([&](std::span<uint32_t> lists, auto& found) {
      if (HintDocs(lists)) {
        HintPositions(lists);
      }
      std::optional<Leaf> leaf;
      for (const auto list : lists) {
        Open(leaf, list);
        for (auto doc = leaf->Next(); !doc_limits::eof(doc);
             doc = leaf->Next()) {
          keep(doc, leaf->Positions(), found);
        }
      }
    });
  }

  template<typename Keep>
  FoundParts Among(const DocNumbers& numbers, const BitsetStorage& among,
                   Keep&& keep) const {
    return InParts([&](std::span<uint32_t> lists, auto& found) {
      lists = lists.first(KeepIf(lists, [&](uint32_t list) {
        const auto& meta = _state.metas[list];
        const auto next = numbers.NotBefore(meta.first);
        return next <= meta.last &&
               (meta.docs_count != 2 || next == meta.first ||
                Has(numbers.Bits(), meta.last));
      }));
      std::optional<Leaf> leaf;
      if (HintDocs(lists)) {
        uint32_t needed[kPartLists];
        absl::c_copy(lists, needed);
        const auto count = KeepIf({needed, lists.size()}, [&](uint32_t list) {
          if (_state.metas[list].docs_count > doc_limits::kBlockSize) {
            return false;
          }
          Open(leaf, list);
          leaf->Next();
          return absl::c_any_of(leaf->Onward(),
                                [&](doc_id_t doc) { return Has(among, doc); });
        });
        HintPositions({needed, count});
      }
      for (const auto list : lists) {
        Open(leaf, list);
        doc_id_t kept[doc_limits::kBlockSize];
        for (auto next = numbers.NotBefore(_state.metas[list].first);
             !doc_limits::eof(next) && !doc_limits::eof(leaf->Seek(next));) {
          const auto docs = leaf->Onward();
          next = numbers.NotBefore(docs.back() + 1);
          uint32_t count = 0;
          for (const auto doc : docs) {
            kept[count] = doc;
            count += static_cast<uint32_t>(Has(among, doc));
          }
          for (uint32_t i = 0; i != count; ++i) {
            leaf->Seek(kept[i]);
            keep(kept[i], leaf->Positions(), found);
          }
        }
      }
    });
  }

 private:
  static constexpr uint32_t kPartLists = 1024;

  template<typename Keeps>
  static size_t KeepIf(std::span<uint32_t> lists, Keeps&& keeps) {
    size_t count = 0;
    for (const auto list : lists) {
      lists[count] = list;
      count += static_cast<size_t>(keeps(list));
    }
    return count;
  }

  template<typename Read>
  FoundParts InParts(Read&& read) const {
    FoundParts parts((_end - _begin + kPartLists - 1) / kPartLists);
    On(_client)(parts.size(), [&](size_t part) {
      const auto first = _begin + static_cast<uint32_t>(part) * kPartLists;
      uint32_t lists[kPartLists];
      const std::span all{lists, std::min(kPartLists, _end - first)};
      absl::c_iota(all, first);
      std::vector<Found> found;
      read(all, found);
      parts[part] = std::move(found);
    });
    return parts;
  }

  void Open(std::optional<Leaf>& leaf, uint32_t list) const {
    const auto& h = _state.handles;
    leaf.emplace(_state.metas[list], _state.positions[list], h.doc, h.Layout(),
                 h.bounds, *h.pos, h.pay);
  }

  bool HintDocs(std::span<const uint32_t> lists) const {
    FileRanges ranges;
    for (const auto list : lists) {
      const auto& meta = _state.metas[list];
      if (const auto extent = DocExtent(meta); extent != 0) {
        ranges.push_back({.offset = meta.doc_start, .size = extent});
      }
    }
    const auto& file = *_state.handles.doc;
    if (absl::c_all_of(ranges, [&](const duckdb::FileRange& range) {
          return file.IsResident(range.offset, range.size);
        })) {
      return false;
    }
    Hint(file, ranges);
    return true;
  }

  void HintPositions(std::span<const uint32_t> lists) const {
    FileRanges ranges;
    for (const auto list : lists) {
      const auto& positions = _state.positions[list];
      ranges.push_back({.offset = positions.pos_start,
                        .size = PosExtent(positions, _state.metas[list].freq)});
    }
    Hint(*_state.handles.pos, ranges);
  }

  static void Hint(const duckdb::InputFile& file, FileRanges& ranges) {
    absl::c_sort(ranges, [](const auto& lhs, const auto& rhs) {
      return lhs.offset < rhs.offset;
    });
    file.Hint(ranges);
  }

  const PhraseState& _state;
  duckdb::ClientContext* _client;
  uint32_t _begin;
  uint32_t _end;
};

template<PhraseMatch M, bool HasFreq>
PhraseHits MatchPhrase(const PhraseQuery& query,
                       std::span<const uint32_t> order,
                       std::span<const WordPositions> words,
                       const DocNumbers& numbers) {
  return ResolveMatcher<M, PositionCursor, HasFreq>(
    query, [&]<typename Matcher>(auto&&... args) {
      std::vector<PositionCursor> cursors(words.size());
      Matcher matcher{words.size(), args...};
      for (size_t i = 0; i != words.size(); ++i) {
        matcher.Position(i) = {&cursors[i], query.positions[i]};
      }
      matcher.Finish();
      PhraseHits hits;
      const auto on = [&](uint32_t number) {
        for (auto i = order.size(); i-- != 0;) {
          const auto positions = words[order[i]].Of(number);
          if (positions.empty()) {
            return false;
          }
          cursors[order[i]].On(positions);
        }
        return true;
      };
      for (uint32_t number = 0; number != numbers.Count(); ++number) {
        if (!on(number) || !matcher.Match()) {
          continue;
        }
        hits.docs.push_back(numbers.Doc(number));
        if constexpr (HasFreq) {
          hits.freqs.push_back(matcher.GetFreq());
        }
        if constexpr (Matcher::kHasScale) {
          hits.scales.push_back(matcher.GetScale());
        }
      }
      return hits;
    });
}

std::vector<uint32_t> OrderOf(const PhraseQuery& query) {
  const auto& offsets = query.state.offsets;
  std::vector<uint32_t> order(query.state.Slots());
  absl::c_iota(order, 0U);
  std::swap(order.front(), order[query.rarest]);
  std::sort(order.begin() + 1, order.end(), [&](uint32_t lhs, uint32_t rhs) {
    return offsets[lhs + 1] - offsets[lhs] < offsets[rhs + 1] - offsets[rhs];
  });
  return order;
}

template<PhraseMatch M, typename Leaf>
PhraseHits Read(const PhraseQuery& query) {
  const auto docs_count = static_cast<doc_id_t>(query.Segment().Docs());
  const auto order = OrderOf(query);
  const auto rarest = order.front();
  const auto keep_all = [](doc_id_t doc, auto& positions, auto& found) {
    while (positions.next()) {
      found.push_back({doc, positions.value()});
    }
  };
  auto found = ListReader<Leaf>{query, rarest}.All(keep_all);
  const DocNumbers numbers{DocsOf(docs_count, found)};
  std::vector<WordPositions> words(order.size());
  words[rarest] = WordPositions{found, numbers};

  std::optional<BitsetStorage> left;
  for (size_t i = 1; i != order.size(); ++i) {
    const auto word = order[i];
    const ListReader<Leaf> lists{query, word};
    const auto& among = left ? *left : numbers.Bits();
    if constexpr (IsScaled(M)) {
      found = lists.Among(numbers, among, keep_all);
    } else {
      const auto reach =
        ReachOf({query.positions.begin(), query.positions.end()}, rarest, word);
      found = lists.Among(
        numbers, among, [&](doc_id_t doc, auto& positions, auto& found) {
          for (const int64_t at : words[rarest].Of(numbers.CountBefore(doc))) {
            const auto low =
              std::max<int64_t>(at + reach.low, pos_limits::min());
            const auto high =
              std::min<int64_t>(at + reach.high, pos_limits::eof() - 1);
            if (low > high) {
              continue;
            }
            for (auto pos = positions.seek(low); pos <= high;
                 pos = positions.value()) {
              found.push_back({doc, pos});
              positions.next();
            }
          }
        });
    }
    words[word] = WordPositions{found, numbers};
    if (i + 1 != order.size()) {
      left.emplace(DocsOf(docs_count, found));
    }
  }
  return Resolve<BoolAxis>(query.Stats().stats != nullptr, [&]<bool HasFreq> {
    return MatchPhrase<M, HasFreq>(query, order, words, numbers);
  });
}

}  // namespace

bool ReadsOnce(const PhraseQuery& query, uint64_t interrogations) noexcept {
  constexpr double kReadPhrase = 5000;
  constexpr double kWalkList = 500;
  constexpr double kAskList = 100;
  constexpr double kOpenList = 50;
  constexpr double kOpenColdList = 400;
  constexpr double kWarmLists = 2048;
  constexpr double kReadList = 100;
  constexpr double kReadPosting = 1;
  constexpr double kKeepPosting = 30;
  constexpr double kReadWord = 2;
  const auto lists = static_cast<double>(query.Leaves());
  const auto docs = static_cast<double>(query.Segment().Docs());
  const auto candidates = static_cast<double>(query.EstimateMax());
  const auto others = static_cast<double>(query.Postings()) - candidates;
  double walk = lists * kWalkList;
  if (interrogations != 0) {
    const auto parts =
      std::min<double>(FoldParts(static_cast<doc_id_t>(query.Segment().Docs())),
                       static_cast<double>(interrogations));
    walk = lists * kAskList +
           parts * (lists * kOpenList +
                    std::max(lists - kWarmLists, 0.0) * kOpenColdList);
  }
  return query.state.boosts.empty() &&
         kReadPhrase + docs / kWindowBits * kReadWord +
             candidates * kKeepPosting +
             others * (kReadPosting + kKeepPosting * candidates / docs) <=
           walk - lists * kReadList;
}

PhraseHits ReadPhrase(const PhraseQuery& query) {
  const auto& h = query.state.handles;
  auto hits = Resolve<PhraseMatchAxis>(query, [&]<PhraseMatch M> {
    return Resolve(
      h.doc, [&]<typename Input> { return Read<M, PostingPos<Input>>(query); });
  });
  hits.docs.push_back(doc_limits::kEOF);
  return hits;
}

}  // namespace irs::detail
