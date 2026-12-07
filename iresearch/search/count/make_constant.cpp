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

#include <absl/cleanup/cleanup.h>

#include <span>

#include "iresearch/index/segment_view.hpp"
#include "iresearch/search/count/constant.hpp"
#include "iresearch/search/count/family.hpp"
#include "iresearch/search/count/plan.hpp"
#include "iresearch/search/count/walk.hpp"
#include "iresearch/search/detail/posting_batch.hpp"
#include "iresearch/search/detail/resolve.hpp"
#include "iresearch/search/filters/all_filter.hpp"
#include "iresearch/search/lead/all_docs.hpp"
#include "iresearch/search/lead/make.hpp"
#include "iresearch/search/lead/plan.hpp"
#include "iresearch/search/queries/term_query.hpp"
#include "iresearch/utils/lower_bound.hpp"
#include "iresearch/utils/memory.hpp"
#include "iresearch/utils/owned.hpp"

namespace irs::count {

Root::ptr MakeConstant(PlanMemory& memory, uint64_t count) {
  return MakeArenaUnique<Constant>(memory, count);
}

namespace {

Root::ptr MakeTermWalk(const detail::PostingClause& posting,
                       const Context& ctx) {
  return lead::ResolvePostingDocs<Root::ptr>(
    posting, [&]<typename Leaf>(auto&&... args) -> Root::ptr {
      return MakeShape<Walk, Leaf>(ctx, std::forward<decltype(args)>(args)...);
    });
}

template<typename InputType>
class TermRange : public detail::PostingBatch<InputType, false> {
  using Base = detail::PostingBatch<InputType, false>;

  using Base::_last;
  using Base::_left_in_list;
  using Base::_walk;
  using Base::In;
  using Base::kBlock;
  using Base::ReadDocs;
  using Base::SkipFreqs;

 public:
  void Prepare(const PostingMeta& meta, const duckdb::InputFile* doc_in,
               IndexFeatures layout, bool bounds, bool freq) {
    _docs_count = meta.docs_count;
    this->SetFreqLen(freq);
    this->OpenInput(meta, *doc_in, bounds, true);
    this->ArmWalk(meta, layout, bounds);
  }

  uint64_t AtLeast(doc_id_t doc) {
    if (!_walk.Armed()) {
      if (_cached == 0) {
        _cached = _docs_count;
        _left_in_list = _docs_count;
        ReadDocs(_block.data(), _cached);
        SkipFreqs(_cached);
      }
      return _docs_count - Below(_cached, doc);
    }
    const auto left = _walk.Seek(doc, In());
    if (left == 0) {
      return 0;
    }
    const auto landing = _walk.Landing();
    In().Seek(landing.doc_ptr);
    _last = landing.doc;
    _left_in_list = left;
    const auto len = std::min(left, kBlock);
    ReadDocs(_block.data(), len);
    SkipFreqs(len);
    return left - Below(len, doc);
  }

 private:
  uint32_t Below(uint32_t len, doc_id_t doc) const noexcept {
    const auto* const block = _block.data();
    return static_cast<uint32_t>(
      LeafLowerBound<kBlock>(block, block + len, doc) - block);
  }

  DocsBuf _block;
  uint32_t _docs_count = 0;
  uint32_t _cached = 0;
};

class TermCount final : public Root {
 public:
  TermCount(PlanMemory& memory, const detail::PostingClause& posting,
            bool partial) noexcept
    : _memory{memory}, _posting{posting}, _partial{partial} {}

  uint64_t Run(doc_id_t min, doc_id_t max) final {
    if (!_partial) {
      return Count(min, max);
    }
    if (_pending_end == min) {
      _pending_end = max;
      return 0;
    }
    const auto flushed = Finish();
    _pending_begin = min;
    _pending_end = max;
    return flushed;
  }

  uint64_t Finish() final {
    if (_pending_begin == _pending_end) {
      return 0;
    }
    const auto count = Count(_pending_begin, _pending_end);
    _pending_begin = _pending_end = doc_limits::invalid();
    return count;
  }

 private:
  uint64_t Count(doc_id_t min, doc_id_t max) {
    const auto count = _posting.state.cookie.docs_count;
    const bool from_start = min == doc_limits::min();
    const bool to_end = doc_limits::eof(max);
    if (from_start && to_end) {
      return count;
    }
    if (count == 1) {
      const auto doc = doc_limits::min() + _posting.state.cookie.doc_delta;
      return min <= doc && doc < max;
    }
    const auto above = from_start ? count : Rank(min);
    const auto below = to_end ? 0 : Rank(max);
    SDB_ASSERT(above >= below);
    return above - below;
  }

  uint64_t Rank(doc_id_t doc) {
    if (doc != _rank_doc) {
      _rank_doc = doc;
      _rank = Source().AtLeast(doc);
    }
    return _rank;
  }

  struct RankSource : memory::ArenaOnly {
    virtual ~RankSource() = default;

    virtual uint64_t AtLeast(doc_id_t doc) = 0;
  };

  template<typename InputType>
  struct RankSourceOf final : RankSource {
    uint64_t AtLeast(doc_id_t doc) final { return impl.AtLeast(doc); }
    TermRange<InputType> impl;
  };

  RankSource& Source() {
    if (!_ranks) {
      const auto& own = *_posting.state.reader;
      const auto* const doc = detail::DocOf(own);
      _ranks = Resolve(
        detail::DocOf(own), [&]<typename Input> -> ArenaUniquePtr<RankSource> {
          auto out = MakeArenaUnique<RankSourceOf<Input>>(_memory);
          out->impl.Prepare(_posting.state.cookie, doc, detail::LayoutOf(own),
                            detail::BoundsOf(own), detail::FreqOf(own));
          return out;
        });
    }
    return *_ranks;
  }

  PlanMemory& _memory;
  detail::PostingClause _posting;
  ArenaUniquePtr<RankSource> _ranks;
  doc_id_t _rank_doc = doc_limits::invalid();
  uint64_t _rank = 0;
  doc_id_t _pending_begin = doc_limits::invalid();
  doc_id_t _pending_end = doc_limits::invalid();
  bool _partial;
};

class AllCount final : public Root {
 public:
  explicit AllCount(doc_id_t count) noexcept
    : _end{doc_limits::min() + count} {}

  uint64_t Run(doc_id_t min, doc_id_t max) final {
    const auto stop = std::min(max, _end);
    return stop > min ? stop - min : 0;
  }

 private:
  doc_id_t _end;
};

class Sum final : public Root {
 public:
  explicit Sum(containers::Fixed<Root*>&& parts) noexcept
    : _parts{std::move(parts)} {}

  ~Sum() final { DestroyEach(_parts); }

  uint64_t Run(doc_id_t min, doc_id_t max) final {
    uint64_t count = 0;
    for (auto& part : _parts) {
      count += part->Run(min, max);
    }
    return count;
  }

  uint64_t Finish() final {
    uint64_t count = 0;
    for (auto& part : _parts) {
      count += part->Finish();
    }
    return count;
  }

 private:
  containers::Fixed<Root*> _parts;
};

}  // namespace

Root::ptr MakeAllCount(PlanMemory& memory, doc_id_t count) {
  return MakeArenaUnique<AllCount>(memory, count);
}

Root::ptr MakeTermCount(PlanMemory& memory,
                        const detail::PostingClause& posting, bool partial) {
  return MakeArenaUnique<TermCount>(memory, memory, posting, partial);
}

Root::ptr MakeSum(PlanMemory& memory, containers::Fixed<Root*>&& parts) {
  return MakeArenaUnique<Sum>(memory, std::move(parts));
}

Root::ptr MakeSum(PlanMemory& memory, Root::ptr lhs, Root::ptr rhs) {
  containers::Fixed<Root*> parts{memory, 2};
  absl::Cleanup drop = [&] noexcept { DestroyEach(parts); };
  parts[0] = lhs.release();
  parts[1] = rhs.release();
  return MakeSum(memory, std::move(parts));
}

Root::ptr Family::MakePosting(const detail::PostingClause& posting,
                              const SegmentView&, const Context& ctx,
                              ScoreMergeType) {
  if (ctx.table == nullptr) {
    return MakeTermCount(ctx.memory, posting, ctx.partial);
  }
  return MakeTermWalk(posting, ctx);
}

Root::ptr Family::MakeAll(const SegmentView& segment, const Context& ctx,
                          ScoreMergeType, score_t) {
  if (!ctx.table && segment.LiveDocs() == segment.Docs()) {
    return MakeArenaUnique<AllCount>(ctx.memory,
                                     static_cast<doc_id_t>(segment.Docs()));
  }
  return MakeShape<Walk, lead::AllDocs>(ctx, segment);
}

}  // namespace irs::count
