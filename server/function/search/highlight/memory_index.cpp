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

#include "server/function/search/highlight/memory_index.hpp"

#include <absl/algorithm/container.h>
#include <absl/functional/overload.h>

#include <memory>
#include <ranges>
#include <span>
#include <tuple>
#include <utility>
#include <variant>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/search/filters/automaton.hpp"
#include "iresearch/search/filters/boolean.hpp"
#include "iresearch/search/filters/prefix.hpp"
#include "iresearch/search/filters/range.hpp"
#include "iresearch/search/filters/term.hpp"
#include "iresearch/search/match/ngram_slots.hpp"
#include "iresearch/search/match/phrase_of.hpp"
#include "iresearch/search/offsets/impl.hpp"
#include "iresearch/search/offsets/ngram.hpp"
#include "iresearch/search/offsets/phrase.hpp"
#include "iresearch/search/queries/ngram_similarity.hpp"
#include "iresearch/search/queries/phrase.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/index_scan/offsets_writer.hpp"

namespace sdb::connector::highlight {
namespace {

template<typename T>
T At(T* const* blocks, uint32_t i) noexcept {
  return blocks[i >> irs::ScatterScratch::kBlockShift]
               [i & irs::ScatterScratch::kBlockMask];
}

class MemoryPosition final : public irs::PosAttr {
 public:
  void Bind(const irs::ScatteredField& rows, uint32_t begin, uint32_t end) {
    _rows = &rows;
    _begin = begin;
    _end = end;
    reset();
  }

  irs::Attribute* GetMutable(irs::TypeInfo::type_id id) noexcept final {
    return id == irs::Type<irs::OffsAttr>::id() ? &_offsets : nullptr;
  }

  uint32_t DocFreq() const noexcept { return _end - _begin; }

  void reset() final {
    _next = _begin;
    _value = irs::pos_limits::invalid();
  }

  bool next() final {
    if (_next == _end) {
      _value = irs::pos_limits::eof();
      return false;
    }
    _value = At(_rows->PosBlocks(), _next);
    _offsets.start = At(_rows->OffsStartBlocks(), _next);
    _offsets.end = At(_rows->OffsEndBlocks(), _next++);
    return true;
  }

  value_t seek(value_t target) final {
    while (_value < target && next()) {
    }
    return _value;
  }

 private:
  const irs::ScatteredField* _rows = nullptr;
  irs::OffsAttr _offsets;
  uint32_t _begin = 0;
  uint32_t _next = 0;
  uint32_t _end = 0;
};

class MemoryPosting {
 public:
  using Position = MemoryPosition;
  static constexpr bool kOffsets = true;

  MemoryPosting() = default;
  MemoryPosting(const irs::ScatteredField& rows, const irs::PostingMeta& meta)
    : _rows{&rows},
      _next{static_cast<uint32_t>(meta.doc_start)},
      _end{_next + meta.freq} {}

  irs::doc_id_t Value() const noexcept { return _doc; }
  const irs::doc_id_t& ValueRef() const noexcept { return _doc; }
  MemoryPosition& Positions() noexcept { return _positions; }

  irs::doc_id_t Probe(irs::doc_id_t target) { return Seek(target); }

  irs::doc_id_t Seek(irs::doc_id_t target) {
    if (target <= _doc) {
      return _doc;
    }
    const auto docs = _rows->DocBlocks();
    while (_next < _end && At(docs, _next) < target) {
      ++_next;
    }
    if (_next == _end) {
      return _doc = irs::doc_limits::kEOF;
    }
    const auto begin = _next;
    _doc = At(docs, _next++);
    while (_next < _end && At(docs, _next) == _doc) {
      ++_next;
    }
    _positions.Bind(*_rows, begin, _next);
    return _doc;
  }

 private:
  MemoryPosition _positions;
  const irs::ScatteredField* _rows = nullptr;
  uint32_t _next = 0;
  uint32_t _end = 0;
  irs::doc_id_t _doc = irs::doc_limits::kInvalid;
};

irs::offsets::Root::ptr MatchPositions(const irs::ScatteredField& rows,
                                       const irs::PhraseQuery& query) {
  using Slot = irs::detail::PhraseVariadicPos<MemoryPosting>;
  const auto& state = query.state;
  return irs::Resolve<irs::detail::PhraseMatchAxis>(
    query, [&]<irs::detail::PhraseMatch M> {
      return irs::detail::ResolveMatcher<M, Slot::Position,
                                         irs::detail::IsScaled(M), true>(
        query,
        [&]<typename Matcher>(auto&&... args) -> irs::offsets::Root::ptr {
          using Slots =
            irs::detail::PhraseSlots<Matcher, MemoryPosting, 0, Slot>;
          return std::make_unique<
            irs::offsets::Impl<irs::offsets::Phrase<Slots>>>(
            state.metas, state.offsets, std::span<const irs::score_t>{},
            std::span<const irs::TermInterval>{query.positions},
            [&](size_t i) { return std::tie(rows, state.metas[i]); },
            std::forward<decltype(args)>(args)...);
        });
    });
}

irs::offsets::Root::ptr MatchPositions(const irs::ScatteredField& rows,
                                       const irs::NGramSimilarityQuery& query) {
  using Slots = irs::detail::NGramSlots<MemoryPosting, false, true>;
  return std::make_unique<irs::offsets::Impl<irs::offsets::NGram<Slots>>>(
    query.Present(),
    [&](MemoryPosting& leaf, size_t i) {
      leaf = MemoryPosting{rows, query.State().metas[i]};
    },
    static_cast<uint32_t>(query.MinMatchCount()), query.TotalTerms());
}

}  // namespace

LightweightMemoryIndex::LightweightMemoryIndex(
  std::shared_ptr<const irs::Filter> filter, irs::field_id id,
  irs::TermPredicate::ptr predicate, std::optional<irs::bytes_view> lower)
  : _filter{std::move(filter)},
    _predicate{std::move(predicate)},
    _lower{lower},
    _fields{irs::Runtime::Get().Buffers().GetBufferAllocator()},
    _sink{_fields.Allocator()},
    _rows{_fields.Allocator(), _scratch},
    _id{id} {}

irs::TokenSink& LightweightMemoryIndex::Begin(const irs::TokenTraits& traits) {
  _sink.Discard();
  _fields.Reset();
  _field = _fields.Emplace(_id, irs::StringLayout::kStrings,
                           irs::IndexFeatures::Freq | irs::IndexFeatures::Pos |
                             irs::IndexFeatures::Offs);
  _field->Configure(traits);
  _sink.Bind(*this, nullptr);
  return _sink;
}

void LightweightMemoryIndex::Consume(irs::TokenBatch& batch,
                                     irs::DocRuns runs) {
  if (!_field->InvertBlock(batch, runs)) {
    THROW_SQL_ERROR(
      ERR_CODE(_field->ErrorCode()),
      ERR_MSG("could not index the text to highlight: ", _field->Error()));
  }
}

LightweightMemoryIndex LightweightMemoryIndex::Create(
  std::shared_ptr<const irs::Filter> filter, irs::field_id id) {
  SDB_ASSERT(filter);
  irs::TermPredicate::ptr predicate;
  std::optional<irs::bytes_view> lower;
  const auto bind = [&]<typename Leaf>() {
    if (filter->type() != irs::Type<Leaf>::id()) {
      return false;
    }
    const auto& leaf = irs::utils::downCast<Leaf>(*filter);
    if (leaf.field_id() == id && leaf.dict() == irs::StringLayout::kStrings) {
      predicate = leaf.CompileTermPredicate();
      if constexpr (requires { leaf.options().term; }) {
        lower = leaf.options().term;
      }
    }
    return true;
  };
  if (!bind.operator()<irs::ByTerm>() && !bind.operator()<irs::ByPrefix>() &&
      !bind.operator()<irs::ByRange>() && !bind.operator()<irs::ByPrefixes>()) {
    bind.operator()<irs::AutomatonFilter>();
  }
  return {std::move(filter), id, std::move(predicate), lower};
}

void LightweightMemoryIndex::MatchTerms() {
  const auto ranks = std::views::iota(size_t{0}, _rows.TermCount());
  const auto term = [&](size_t i) { return _rows.TermAt(i).AsBytesView(); };
  const auto below = [&](size_t i, irs::bytes_view key) {
    return term(i) < key;
  };
  auto it = _lower ? absl::c_lower_bound(ranks, *_lower, below) : ranks.begin();
  for (; it != ranks.end(); ++it) {
    if (_predicate->Accepts(term(*it))) {
      _terms.emplace_back(static_cast<uint32_t>(_rows.TermBegin(*it)),
                          static_cast<uint32_t>(_rows.TermEnd(*it)), 0);
    } else if (_lower) {
      break;
    }
  }
}

void LightweightMemoryIndex::Prepare(uint32_t count) {
  auto reader = std::make_shared<irs::SegmentReader>(
    std::vector<std::unique_ptr<irs::ColumnReader>>{});
  auto& terms = reader->AddPiece(_field->Meta(), _rows.KeyWidth());
  const auto docs = _rows.DocBlocks();
  for (size_t i = 0; i < _rows.TermCount(); ++i) {
    const auto begin = static_cast<uint32_t>(_rows.TermBegin(i));
    const auto end = static_cast<uint32_t>(_rows.TermEnd(i));
    irs::PostingMeta meta{.docs_count = 1,
                          .freq = end - begin,
                          .first = At(docs, begin),
                          .last = At(docs, begin),
                          .doc_start = begin};
    for (auto j = begin + 1; j < end; ++j) {
      const auto doc = At(docs, j);
      meta.docs_count += doc != meta.last;
      meta.last = doc;
    }
    terms.Add(_rows.TermAt(i).AsBytesView(), {.meta = meta});
  }
  reader->SealPiece(terms, _field->Log().DocTokens().Size(),
                    _field->Log().Size());
  const irs::Segment segment{0, count, 0, std::move(reader)};
  const irs::SegmentView view{segment, nullptr, nullptr, 0};
  FieldEntry field{.id = _id};
  OffsetsCollector visitor{std::span{&field, 1}};
  irs::PreparePositiveLeaves(
    *_filter, view, {.needs_terms = true, .columnar_offsets = true},
    [&](irs::QueryBuilder::ptr query) {
      query->Visit(visitor, irs::kNoBoost);
      for (const auto& entry : field.state.entries) {
        std::visit(absl::Overload{
                     [&](TermEntry term) {
                       const auto begin =
                         static_cast<uint32_t>(term.cookie->doc_start);
                       _terms.emplace_back(begin, begin + term.cookie->freq, 0);
                     },
                     [&](const auto* q) {
                       _positional.entries.push_back(
                         {.root = MatchPositions(_rows, *q)});
                     }},
                   entry.filter);
      }
      field.state.Clear();
    });
}

void LightweightMemoryIndex::Write(uint32_t count, size_t limit,
                                   duckdb::Vector& result) {
  _sink.Finish();
  _terms.clear();
  _positional.Clear();
  if (_field->Log().Size()) {
    _rows.Reset(*_field);
    if (_predicate) {
      MatchTerms();
    } else {
      Prepare(count);
    }
  }
  const auto sources = _terms.size() + _positional.entries.size();
  _heads.assign(count, 0);
  const auto enqueue = [&](uint32_t id) {
    auto& cursor = _terms[id - 1];
    if (cursor.at < cursor.end) {
      const auto doc = At(_rows.DocBlocks(), cursor.at);
      cursor.next = std::exchange(_heads[doc], id);
    }
  };
  for (size_t i = 0; i < _terms.size(); ++i) {
    enqueue(static_cast<uint32_t>(i + 1));
  }
  for (uint32_t row = 0; row < count; ++row) {
    _hits.clear();
    for (auto id = _heads[row]; id;) {
      auto& cursor = _terms[id - 1];
      const auto next = cursor.next;
      const auto first = cursor.at;
      do {
        const auto i = cursor.at++;
        if (i - first < limit) {
          _hits.emplace_back(At(_rows.OffsStartBlocks(), i),
                             At(_rows.OffsEndBlocks(), i));
        }
      } while (cursor.at < cursor.end && At(_rows.DocBlocks(), cursor.at) ==
                                           static_cast<irs::doc_id_t>(row));
      enqueue(id);
      id = next;
    }
    if (!_positional.entries.empty()) {
      AppendRowOffsets(_positional, row, limit, _hits);
    }
    FinishRowOffsets(_hits, sources, limit);
    WriteRowOffsets(result, row, _hits);
  }
}

}  // namespace sdb::connector::highlight
