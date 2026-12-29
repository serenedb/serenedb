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

#include <absl/algorithm/container.h>

#include <memory>
#include <optional>

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/formats/term_dict/block_filter.hpp"
#include "iresearch/formats/term_dict/cursor.hpp"
#include "iresearch/formats/term_dict/index_walk.hpp"
#include "iresearch/index/segment/reader.hpp"
#include "iresearch/utils/string/string.hpp"

namespace irs::term_dict {
namespace {

template<typename A>
KeyFilter MakeFilter(const A& a) {
  if constexpr (requires { a.RequiredSuffixes(); }) {
    return KeyFilter{a.RequiredSuffixes(), a.ExemptKeys(), a.RequiredInfix()};
  } else {
    return KeyFilter{{}, {}, {}};
  }
}

template<typename A>
bstring UpperBound(const A& a) {
  constexpr size_t kMaxBound = 64;
  bstring upper;
  for (auto state = a.Start(); upper.size() != kMaxBound;) {
    const auto range = LiveRangeOf(a, state);
    if (range.lo > range.hi) {
      break;
    }
    upper.push_back(static_cast<byte_type>(range.hi));
    state = a.Step(state, static_cast<byte_type>(range.hi));
    if (!A::Alive(state)) {
      break;
    }
  }
  while (!upper.empty() && upper.back() == 0xFF) {
    upper.pop_back();
  }
  if (!upper.empty()) {
    ++upper.back();
  }
  return upper;
}

constexpr uint64_t kMaxWalkPrefetch = uint64_t{256} << 20;

template<typename A>
bool MayAcceptState(const A& a, const typename A::State& state) {
  if constexpr (A::kMayBeUnknown) {
    if (A::Unknown(state)) {
      return true;
    }
  }
  typename A::PayloadType payload{};
  return a.Accept(state, payload);
}

template<typename A>
class ColdPlan final : public ColdBlocks {
 public:
  using State = typename A::State;

  ColdPlan(const TermReaderImpl& field, BlockMasks<A>& masks, const A& a,
           const PrefixTrie* trie) noexcept
    : _field{&field}, _masks{&masks}, _a{&a}, _trie{trie} {}

  void Arm(uint32_t end) noexcept { _end = end; }

  void Reached(uint32_t block) final {
    if (block < _end) {
      Run(block, _end);
    }
    _end = 0;
  }

 private:
  void Run(uint32_t block, uint32_t end) {
    _limit = _field->BlockOffset(block) + kMaxWalkPrefetch;
    _stop = end;
    _begin = block;
    _next = block;
    _full = false;
    _runs.clear();
    if (_trie) {
      PlanTrie();
    } else {
      for (; block < end && !_full; ++block) {
        Add(block);
      }
    }
    Flush();
    if (!_runs.empty()) {
      _field->Store().Input().Prefetch(_runs);
    }
  }

  void Add(uint32_t block) {
    if (block < _next || _full) {
      return;
    }
    if (block >= _stop || _field->BlockOffset(block) >= _limit) {
      _full = true;
      return;
    }
    if (!_masks->Holds(block)) {
      return;
    }
    if (block != _next) {
      Flush();
      _begin = block;
    }
    _next = block + 1;
  }

  void Flush() {
    if (_begin != _next) {
      const uint64_t offset = _field->BlockOffset(_begin);
      _runs.push_back(
        {.offset = offset, .size = _field->BlockOffset(_next) - offset});
      _begin = _next;
    }
  }

  void PlanTrie() {
    auto state = _a->Start();
    for (const auto byte : _trie->Chain()) {
      state = _a->Step(state, byte);
      if (!A::Alive(state)) {
        return;
      }
    }
    _prunes = _masks->Prunes();
    PlanNode(0, state, 0, _trie->Separators());
  }

  void PlanChild(uint32_t node, State state, uint32_t seps, uint32_t end) {
    if (_full || end < _next ||
        (_prunes && !_holding.Any(*_masks, std::max(seps, _next), end))) {
      return;
    }
    if constexpr (A::kMayBeUnknown) {
      if (A::Unknown(state)) {
        for (auto block = seps; block <= end && !_full; ++block) {
          Add(block);
        }
        return;
      }
    }
    if (!_trie->Edged(node)) {
      PlanNode(node, state, seps, end);
      return;
    }
    bool below = false;
    bool above = false;
    bool through = true;
    for (const auto byte : _trie->Edge(node)) {
      const auto live = LiveRangeOf(*_a, state);
      below = below || MayAcceptState(*_a, state) ||
              (live.lo <= live.hi && live.lo < byte);
      above = above || (live.lo <= live.hi && live.hi > byte);
      state = _a->Step(state, byte);
      if (!A::Alive(state)) {
        through = false;
        break;
      }
    }
    if (below) {
      Add(seps);
    }
    if (through) {
      PlanNode(node, state, seps, end);
    }
    if (above) {
      Add(end);
    }
  }

  void PlanNode(uint32_t node, const State& state, uint32_t seps,
                uint32_t end) {
    const bool open = _trie->Open(node);
    const uint32_t self = seps + (_trie->Separator(node) ? 1 : 0);
    if (_trie->Leaf(node)) {
      if (open || (_trie->Terminal(node) && MayAcceptState(*_a, state))) {
        Add(self);
      }
      return;
    }
    if (open ? MayAcceptState(*_a, state)
             : _trie->Terminal(node) && MayAcceptState(*_a, state)) {
      Add(self);
    }
    const auto live = LiveRangeOf(*_a, state);
    if (live.lo > live.hi) {
      return;
    }
    uint32_t gap = 0;
    const auto run = _trie->RunOf(node, seps);
    for (auto it = _trie->ChildrenOf(node, open ? 0 : live.lo); !_full;) {
      const uint32_t label = it.Label();
      if (open && gap < label && gap <= live.hi && label - 1 >= live.lo) {
        Add(label != kNoLabel ? _trie->SpanOf(run, it.Node()).seps : end);
      }
      if (label == kNoLabel || label > live.hi) {
        return;
      }
      const uint32_t child = it.Node();
      it.Next();
      gap = label + 1;
      if (label < live.lo || label > live.hi) {
        continue;
      }
      const auto next = _a->Step(state, static_cast<byte_type>(label));
      if (!A::Alive(next)) {
        continue;
      }
      const auto span = _trie->SpanOf(run, child);
      PlanChild(child, next, span.seps, span.end);
    }
  }

  const TermReaderImpl* _field;
  BlockMasks<A>* _masks;
  const A* _a;
  const PrefixTrie* _trie;
  containers::SmallVector<duckdb::FileRange, 16> _runs;
  HoldingCursor _holding;
  uint64_t _limit = 0;
  uint32_t _end = 0;
  uint32_t _stop = 0;
  uint32_t _begin = 0;
  uint32_t _next = 0;
  bool _full = false;
  bool _prunes = false;
};

template<typename A>
BlockRange WalkBlocks(const TermReaderImpl& field, const A& a,
                      BlockRange part) {
  if (field.OneBlock()) {
    return {.begin = 0, .end = 1};
  }
  PaddedKey key;
  return {
    .begin = std::max(part.begin, field.Index().BlockOf(key.Assign(
                                    field.KeyPrefix(), a.LowerBound()))),
    .end = std::min(part.end, field.Index().BlockEnd(UpperBound(a))),
  };
}

template<typename A>
void Readahead(Cursor& cursor, ColdPlan<A>& plan, BlockRange blocks) {
  if (blocks.begin >= blocks.end) {
    cursor.ReadaheadUntil(0, false);
    return;
  }
  const auto& field = cursor.Field();
  const uint64_t range =
    field.BlockOffset(blocks.end) - field.BlockOffset(blocks.begin);
  cursor.ReadaheadUntil(range <= kMaxWalkPrefetch ? 0 : blocks.end, false);
  plan.Arm(blocks.end);
  cursor.WatchCold(plan);
}

template<typename A>
class AcceptorIterator : public SeekTermIterator {
 public:
  using State = typename A::State;

  AcceptorIterator(const TermReaderImpl& field, const A& a,
                   const KeyFilter* filter = nullptr, BlockRange part = {})
    : _a{&a},
      _trie{UsesTrie(field.Index(), a) ? &field.Index().Trie() : nullptr},
      _k{field.KeyPrefix().size()},
      _by_literal{MatchesByLiteral(a)},
      _cursor{field},
      _masks{field.Index(), a, part},
      _plan{field, _masks, a, _trie},
      _filter{filter ? filter->Fork() : MakeFilter(a)},
      _targets{a, field.KeyPrefix().size()},
      _blocks{WalkBlocks(field, a, part)} {
    if constexpr (A::kHasPayload) {
      _pay.value = {&_payload, sizeof(_payload)};
    }
    if (!field.OneBlock()) {
      Readahead(_cursor, _plan, _blocks);
    }
  }

  Attribute* GetMutable(TypeInfo::type_id type) noexcept final {
    if constexpr (A::kHasPayload) {
      if (type == irs::Type<PayAttr>::id()) {
        return &_pay;
      }
    }
    return type == irs::Type<TermAttr>::id() ? &_term : nullptr;
  }

  bytes_view value() const noexcept final { return _term.value; }

  bool next() final {
    switch (_position) {
      case Position::After:
        return false;
      case Position::Before:
        if (!Start(_a->LowerBound())) {
          return End();
        }
        break;
      case Position::At:
        if (!Advance()) {
          _in_region = false;
        }
        break;
    }
    return Run() || End();
  }

  SeekResult seek_ge(bytes_view target) final {
    if (!Start(target) || !Run()) {
      End();
      return SeekResult::End;
    }
    return value() == target ? SeekResult::Found : SeekResult::NotFound;
  }

  bool seek(bytes_view target) final {
    return seek_ge(target) == SeekResult::Found;
  }

  void AskEvery(uint32_t loads, Splits splits) final {
    _every = _loads = loads;
    _splits = splits;
  }

  ptr Part(size_t part, size_t parts) const final {
    SDB_ASSERT(part < parts);
    const auto stop = _masks.End();
    const auto cut = [&](size_t i) {
      return stop + static_cast<uint32_t>(i * (_blocks.end - stop) / parts);
    };
    return std::make_unique<AcceptorIterator>(
      _cursor.Field(), *_a, &_filter,
      BlockRange{
        .begin = cut(part),
        .end = part + 1 == parts ? BlockRange::kLast : cut(part + 1),
      });
  }

  const PostingMeta& cookie() const final { return _cursor.Meta(); }

  PostingPositions positions() const final { return _cursor.Positions(); }

 private:
  struct Region {
    uint32_t block;
    uint32_t base;
    int32_t hi;
    bytes_view rest;
  };

  enum class Cur : uint8_t {
    kNone,
    kFresh,
    kSeen,
    kEnd,
  };

  enum class Exit : uint8_t {
    kLeft,
    kNoTarget,
    kBeyond,
    kBlockEnd,
  };

  enum class Stage : uint8_t {
    kEdge,
    kStep,
    kStart,
    kGap,
    kChild,
    kAbove,
    kPop,
  };

  enum class Edged : uint8_t {
    kFree,
    kBelow,
    kThrough,
    kAbove,
  };

  struct Frame {
    PrefixTrie::Children it;
    LabelRange live;
    uint32_t node;
    uint32_t seps;
    uint32_t base;
    uint32_t depth;
    uint32_t end;
    uint32_t first;
    uint32_t from;
    Stage stage;
    Edged edged;
    bool edge;
    bool open;
    bool bounded;
    bool head;
    PrefixTrie::Run run;
  };

  bool End() noexcept {
    _position = Position::After;
    _term.value = {};
    _in_region = false;
    return false;
  }

  bool Load(uint32_t block) {
    if (_loads == 0 && StopsAt(block)) [[unlikely]] {
      return false;
    }
    --_loads;
    _cursor.Load(block);
    return true;
  }

  IRS_NO_INLINE bool StopsAt(uint32_t block) {
    SDB_ASSERT(block >= _blocks.begin);
    _loads = _every;
    if (block >= _blocks.end ||
        !(*_splits)(block - _blocks.begin + 1, _blocks.end - block)) {
      return false;
    }
    _masks.StopAt(block);
    _prunes = true;
    return true;
  }

  bool Start(bytes_view term) {
    const auto& field = _cursor.Field();
    _in_region = false;
    _cur = Cur::kNone;
    _bound.assign(field.KeyPrefix());
    _bound.append(term);
    if (term > field.Index().MaxTerm()) {
      return false;
    }
    return _trie ? StartTrie() : StartBlocks();
  }

  bool Run() {
    for (;;) {
      if (_in_region) {
        if (Scan()) {
          return true;
        }
        _in_region = false;
      }
      if (!(_trie ? StepTrie() : StepBlocks())) {
        return false;
      }
    }
  }

  bool MayAccept(const State& state) const {
    return MayAcceptState(*_a, state);
  }

  bool Accepts(bytes_view key, const State& state) {
    if constexpr (A::kMayBeUnknown) {
      if (A::Unknown(state)) {
        if constexpr (A::kHasPayload) {
          return _a->Matches(key, _payload);
        } else {
          return _a->Matches(key);
        }
      }
    }
    return _a->Accept(state, _payload);
  }

  static bool Below(const Region& region, bytes_view key) noexcept {
    if (region.hi < 0 || key.size() == region.base) {
      return true;
    }
    const int byte = key[region.base];
    if (byte != region.hi) {
      return byte < region.hi;
    }
    const auto tail = key.substr(region.base + 1);
    const size_t common = CommonPrefixLength(tail, region.rest);
    if (common == region.rest.size()) {
      return false;
    }
    return common == tail.size() || tail[common] < region.rest[common];
  }

  IRS_FORCE_INLINE bool Inside() {
    if (_valid < _region.base) [[unlikely]] {
      _exit = Exit::kLeft;
      return false;
    }
    return _region.hi < 0 || InsideBounded();
  }

  IRS_NO_INLINE bool InsideBounded() {
    const auto& region = _region;
    if (_valid > region.base && region.rest.empty()) {
      return true;
    }
    auto& entries = _cursor.Entries();
    const int byte = entries.ByteAt(region.base);
    if (byte < region.hi) {
      return true;
    }
    if (byte == region.hi && !region.rest.empty()) {
      entries.Materialize();
      if (Below(region, entries.Key())) {
        return true;
      }
    }
    _exit = Exit::kLeft;
    return false;
  }

  IRS_NO_INLINE bool EnterRegion(const Region& region, bytes_view start,
                                 size_t valid) {
    if (!_masks.Holds(region.block)) {
      return false;
    }
    auto& entries = _cursor.Entries();
    const bool current = _cursor.BlockIndex() == region.block;
    if (current && _cur == Cur::kEnd) {
      return false;
    }
    if (current && _cur == Cur::kFresh) {
      entries.Materialize();
      const auto key = entries.Key();
      if (key >= start) {
        return Resume(region, std::min(valid, CommonPrefixLength(key, start)));
      }
    }
    if (!_targets.TargetFrom(start, valid, region.base) ||
        !Below(region, _targets.Key())) {
      return false;
    }
    if (!current && !Load(region.block)) {
      return false;
    }
    if (!entries.LowerBound(_targets.View())) {
      _cur = Cur::kEnd;
      return false;
    }
    return Resume(region, std::min(valid, entries.Shared()));
  }

  bool Resume(const Region& region, size_t valid) {
    _cur = Cur::kFresh;
    _region = region;
    _valid = valid;
    _check = true;
    _filter.Restart();
    if (!Inside()) {
      return false;
    }
    _in_region = true;
    return true;
  }

  IRS_FORCE_INLINE bool Advance() {
    if (_cursor.AtBlockEnd()) [[unlikely]] {
      _cur = Cur::kEnd;
      _exit = Exit::kBlockEnd;
      return false;
    }
    auto& entries = _cursor.Entries();
    const size_t lcp = _filter.Defers() ? entries.Skip() : entries.Next();
    _check = lcp <= _valid;
    _valid = std::min(_valid, lcp);
    _filter.Share(lcp);
    _cur = Cur::kFresh;
    return Inside();
  }

  bool Retarget(bytes_view key, size_t depth) {
    _cur = Cur::kSeen;
    if (!_targets.NextTarget(key, depth, _region.base)) {
      _exit = Exit::kNoTarget;
      return false;
    }
    if (!Below(_region, _targets.Key())) {
      _exit = Exit::kLeft;
      return false;
    }
    auto& entries = _cursor.Entries();
    if (!entries.SeekAhead(_targets.View(), depth)) {
      _cur = Cur::kEnd;
      _exit = Exit::kBeyond;
      return false;
    }
    _cur = Cur::kFresh;
    _filter.Restart();
    _check = true;
    _valid = std::min(depth, entries.Shared());
    return Inside();
  }

  IRS_NO_INLINE bool Scan() {
    auto& entries = _cursor.Entries();
    for (;;) {
      if (_check) {
        _check = false;
        if (const int label = entries.ByteAt(_valid); label >= 0) {
          const auto range = _targets.LiveRange(_valid);
          if (static_cast<uint32_t>(label) < range.lo ||
              static_cast<uint32_t>(label) > range.hi) {
            entries.Materialize();
            if (!Retarget(entries.Key(), _valid)) {
              return false;
            }
            continue;
          }
        }
      }
      if (_filter.Active() && _filter.Rejects(entries, _k)) {
        _valid = std::min<size_t>(_valid, _filter.SkipRejected(entries, _k));
        if (!Advance()) {
          return false;
        }
        continue;
      }
      entries.Materialize();
      const auto key = entries.Key();
      const size_t depth = _targets.StepAlong(key, _valid);
      _valid = depth;
      if (depth != key.size()) {
        if (!Retarget(key, depth)) {
          return false;
        }
        continue;
      }
      if (Accepts(key.substr(_k), _targets.StateAt(depth))) {
        _cur = Cur::kSeen;
        _position = Position::At;
        _term.value = key.substr(_k);
        return true;
      }
      if (!Advance()) {
        return false;
      }
    }
  }

  bool StartBlocks() {
    const auto& field = _cursor.Field();
    _at = field.Index().BlockOf(_probe.Assign(_bound));
    return EnterBlock(_at, _bound) || StepBlocks();
  }

  bool EnterBlock(uint32_t block, bytes_view start) {
    _at = block;
    if (!_masks.Holds(block)) {
      _exit = Exit::kBlockEnd;
      return false;
    }
    size_t valid = _k;
    if (!_targets.TargetFrom(start, valid, _k)) {
      _exit = Exit::kNoTarget;
      return false;
    }
    if (_cursor.BlockIndex() != block && !Load(block)) {
      _exit = Exit::kBlockEnd;
      return false;
    }
    auto& entries = _cursor.Entries();
    if (!entries.LowerBound(_targets.View())) {
      _cur = Cur::kEnd;
      _exit = Exit::kBeyond;
      return false;
    }
    _cur = Cur::kFresh;
    _region = Region{
      .block = block,
      .base = static_cast<uint32_t>(_k),
      .hi = -1,
    };
    _valid = std::min(valid, entries.Shared());
    _check = true;
    _filter.Restart();
    _in_region = true;
    return true;
  }

  bool StepBlocks() {
    const auto& field = _cursor.Field();
    const uint32_t blocks = field.Blocks();
    if (_exit == Exit::kNoTarget) {
      return false;
    }
    if (_exit == Exit::kBeyond) {
      if (_targets.Key().substr(_k) > field.Index().MaxTerm() ||
          _at + 1 >= blocks) {
        return false;
      }
      _probe.Assign(_targets.Key());
      return EnterBlock(field.Index().FindFrom(_at + 1, _probe.View()),
                        _probe.Key()) ||
             StepBlocks();
    }
    for (uint32_t block = _masks.NextHolding(_at + 1); block < blocks;
         block = _masks.NextHolding(block + 1)) {
      if (!Load(block)) {
        return false;
      }
      _at = block;
      auto& entries = _cursor.Entries();
      if (_by_literal) {
        if (!_filter.Enter(entries)) {
          continue;
        }
      } else {
        entries.Next();
      }
      _cur = Cur::kFresh;
      _region = Region{
        .block = block,
        .base = static_cast<uint32_t>(_k),
        .hi = -1,
      };
      _valid = _k;
      _check = true;
      _filter.Restart();
      _in_region = true;
      return true;
    }
    return false;
  }

  bool StartTrie() {
    _prunes = _masks.Prunes();
    _frames.clear();
    _path.assign(_cursor.Field().KeyPrefix());
    _path.append(_trie->Chain());
    if (_targets.StepAlong(_path, _k) != _path.size()) {
      return false;
    }
    const size_t common =
      CommonPrefixLength(bytes_view{_bound}, bytes_view{_path});
    bool bounded = false;
    if (common == _path.size()) {
      bounded = _bound.size() > _path.size();
    } else if (common != _bound.size() && _bound[common] > _path[common]) {
      return false;
    }
    const auto depth = static_cast<uint32_t>(_path.size());
    Frame root{
      .node = 0,
      .seps = 0,
      .base = depth,
      .depth = depth,
      .end = _trie->Separators(),
      .first = 0,
      .from = 0,
      .stage = Stage::kStart,
      .edged = Edged::kFree,
      .edge = false,
      .open = false,
      .bounded = bounded,
      .head = false,
      .run = {.first = 0, .base = _trie->Separator(0) ? 1U : 0U},
    };
    Init(root);
    _frames.push_back(root);
    return true;
  }

  void Init(Frame& frame) {
    frame.live = LiveRangeOf(*_a, _targets.StateAt(frame.depth));
    frame.open = _trie->Open(frame.node);
    frame.stage = Stage::kStart;
  }

  Frame& Slot(uint32_t level) {
    if (_frames.size() <= level) {
      _frames.resize(level + 1);
    }
    return _frames[level];
  }

  void Park(uint32_t level, uint32_t node, uint32_t seps, uint32_t depth,
            uint32_t end, const PrefixTrie::Children& it, LabelRange live,
            PrefixTrie::Run run) {
    Slot(level) = Frame{
      .it = it,
      .live = live,
      .node = node,
      .seps = seps,
      .base = depth,
      .depth = depth,
      .end = end,
      .first = 0,
      .from = 0,
      .stage = Stage::kChild,
      .edged = Edged::kFree,
      .edge = false,
      .open = false,
      .bounded = false,
      .head = false,
      .run = run,
    };
  }

  struct Level {
    Level* up;
    uint32_t node;
    PrefixTrie::Run run;
    uint32_t seps;
    uint32_t end;
    bool known;
  };

  void Resolve(Level& level) const noexcept {
    if (level.known) {
      return;
    }
    const auto spot = SpotIn(*level.up, level.node);
    level.seps = spot.seps;
    level.end = spot.end;
    level.run.base = spot.seps + (_trie->Separator(spot) ? 1 : 0);
    level.known = true;
  }

  IRS_FORCE_INLINE PrefixTrie::Spot SpotIn(Level& here,
                                           uint32_t child) const noexcept {
    Resolve(here);
    if (here.seps == here.end) {
      return {.seps = here.seps, .end = here.seps, .route = 0, .routed = false};
    }
    return _trie->SpotOf(here.run, child);
  }

  void Park(uint32_t level, uint32_t depth, const PrefixTrie::Children& it,
            LabelRange live, Level& here) {
    Resolve(here);
    Park(level, here.node, here.seps, depth, here.end, it, live, here.run);
  }

  IRS_NO_INLINE bool Probe(uint32_t level, uint32_t depth,
                           PrefixTrie::Children& it, LabelRange live,
                           Level& here) {
    const State state = _targets.StateAt(depth);
    while (it.Label() <= live.hi) {
      const uint32_t label = it.Label();
      const uint32_t child = it.Node();
      it.Next();
      PrefixTrie::Spot spot{.seps = 0, .end = 0, .route = 0, .routed = false};
      bool located = false;
      if (_prunes) {
        spot = SpotIn(here, child);
        located = true;
        if (!_holding.Any(_masks, spot.seps, spot.end)) {
          if (_holding.Next() > here.end) {
            return false;
          }
          continue;
        }
      }
      const auto next = _a->Step(state, static_cast<byte_type>(label));
      if (!A::Alive(next)) {
        continue;
      }
      const uint32_t base = depth + 1;
      _targets.SetState(base, next);
      _path.resize(depth);
      _path.push_back(static_cast<byte_type>(label));
      const bool edge = _trie->Edged(child);
      const bool leaf = _trie->Leaf(child);
      if (!edge && !leaf && _filter.Active() && !located) {
        spot = SpotIn(here, child);
        located = true;
      }
      if (!edge && (leaf || (located && InOneBlock(spot.seps, spot.end)))) {
        if (!leaf || _trie->Open(child) ||
            (_trie->Terminal(child) && MayAccept(next))) {
          if (!located) {
            spot = SpotIn(here, child);
            located = true;
          }
          if (EnterRegion(
                {
                  .block = spot.seps + (_trie->Separator(spot) ? 1 : 0),
                  .base = base,
                  .hi = -1,
                },
                PathTo(base), base)) {
            Park(level, depth, it, live, here);
            return true;
          }
        }
        continue;
      }
      if (edge || _trie->Open(child)) {
        if (!located) {
          spot = SpotIn(here, child);
        }
        Park(level, depth, it, live, here);
        auto& frame = Slot(level + 1);
        frame = Frame{
          .node = child,
          .seps = spot.seps,
          .base = base,
          .depth = base,
          .end = spot.end,
          .first = 0,
          .from = 0,
          .stage = Stage::kEdge,
          .edged = Edged::kFree,
          .edge = edge,
          .open = false,
          .bounded = false,
          .head = false,
          .run = {.first = 0,
                  .base = spot.seps + (_trie->Separator(spot) ? 1 : 0)},
        };
        if (!edge) {
          Init(frame);
        }
        return true;
      }
      const auto child_live = LiveRangeOf(*_a, next);
      Level below{
        .up = &here,
        .node = child,
        .run = {.first = 0, .base = 0},
        .seps = 0,
        .end = 0,
        .known = false,
      };
      auto children = _trie->ChildrenOf(child, child_live.lo, below.run.first);
      if (located) {
        below.seps = spot.seps;
        below.end = spot.end;
        below.run.base = spot.seps + (_trie->Separator(spot) ? 1 : 0);
        below.known = true;
      }
      if (_trie->Terminal(child) && MayAccept(next)) {
        Resolve(below);
        if (EnterRegion(
              {
                .block = below.run.base,
                .base = base,
                .hi = static_cast<int32_t>(_trie->ChildrenOf(child, 0).Label()),
              },
              PathTo(base), base)) {
          Park(level, depth, it, live, here);
          Park(level + 1, base, children, child_live, below);
          return true;
        }
      }
      if (Probe(level + 1, base, children, child_live, below)) {
        Park(level, depth, it, live, here);
        return true;
      }
    }
    return false;
  }

  bytes_view PathTo(size_t depth) const noexcept {
    return bytes_view{_path}.substr(0, depth);
  }

  bool InOneBlock(uint32_t seps, uint32_t end) const noexcept {
    return seps == end && _filter.Active();
  }

  IRS_FORCE_INLINE bool Pruned(uint32_t seps, uint32_t end) {
    return _prunes && !_holding.Any(_masks, seps, end);
  }

  IRS_NO_INLINE bool StepTrie() {
    while (!_frames.empty()) {
      auto& f = _frames.back();
      switch (f.stage) {
        case Stage::kEdge: {
          const auto edge = _trie->Edge(f.node);
          f.stage = Stage::kStep;
          f.edged = Edged::kFree;
          if (f.bounded) {
            const auto bound = bytes_view{_bound}.substr(f.base);
            const size_t common = CommonPrefixLength(bound, edge);
            if (common == edge.size()) {
              f.edged = Edged::kThrough;
              f.bounded = _bound.size() > f.base + edge.size();
            } else if (common == bound.size() || bound[common] < edge[common]) {
              f.edged = Edged::kBelow;
              f.bounded = false;
            } else {
              f.edged = Edged::kAbove;
              f.bounded = false;
            }
          }
          if (f.edged == Edged::kThrough || f.edged == Edged::kAbove) {
            continue;
          }
          const Region region{
            .block = f.seps,
            .base = f.base,
            .hi = edge[0],
            .rest = edge.substr(1),
          };
          const auto start =
            f.edged == Edged::kBelow ? bytes_view{_bound} : PathTo(f.base);
          if (EnterRegion(region, start, f.base)) {
            return true;
          }
          continue;
        }
        case Stage::kStep: {
          if (f.edged == Edged::kAbove) {
            f.depth = f.base;
            f.stage = Stage::kAbove;
            continue;
          }
          const auto edge = _trie->Edge(f.node);
          _path.resize(f.base);
          _path.append(edge);
          f.depth = static_cast<uint32_t>(_targets.StepAlong(_path, f.base));
          if (f.depth == _path.size()) {
            Init(f);
          } else {
            f.stage = Stage::kAbove;
          }
          continue;
        }
        case Stage::kStart: {
          const auto& state = _targets.StateAt(f.depth);
          const bool self = !f.bounded;
          if (_trie->Leaf(f.node)) {
            f.stage = Stage::kAbove;
            if (f.open ||
                (self && _trie->Terminal(f.node) && MayAccept(state))) {
              const Region region{
                .block = f.run.base,
                .base = f.depth,
                .hi = -1,
              };
              const auto start =
                f.bounded ? bytes_view{_bound} : PathTo(f.depth);
              if (EnterRegion(region, start, f.depth)) {
                return true;
              }
            }
            continue;
          }
          uint32_t from = f.live.lo;
          bool exact = false;
          if (f.bounded) {
            const uint32_t b = _bound[f.depth];
            if (b > f.live.hi) {
              f.stage = Stage::kAbove;
              continue;
            }
            if (b >= from) {
              from = b;
              exact = true;
            }
          }
          f.bounded = exact;
          f.it = _trie->ChildrenOf(f.node, from, f.run.first);
          f.from = from;
          if (!f.open) {
            f.stage = Stage::kChild;
            if (self && _trie->Terminal(f.node) && MayAccept(state)) {
              const Region region{
                .block = f.run.base,
                .base = f.depth,
                .hi =
                  static_cast<int32_t>(_trie->ChildrenOf(f.node, 0).Label()),
              };
              if (EnterRegion(region, PathTo(f.depth), f.depth)) {
                return true;
              }
            }
            continue;
          }
          f.first = _trie->ChildRange(f.node).begin;
          f.stage = Stage::kGap;
          f.head = self && f.it.Node() == f.first;
          if (self && !f.head && MayAccept(state)) {
            const Region region{
              .block = f.run.base,
              .base = f.depth,
              .hi = static_cast<int32_t>(_trie->ChildrenOf(f.node, 0).Label()),
            };
            if (EnterRegion(region, PathTo(f.depth), f.depth)) {
              return true;
            }
          }
          continue;
        }
        case Stage::kGap: {
          const uint32_t label = f.it.Label();
          const bool exact = f.bounded;
          const bool head = f.head;
          f.head = false;
          f.stage = Stage::kChild;
          const uint32_t last = std::min<uint32_t>(f.live.hi, label - 1);
          if (!exact && f.from > last &&
              (!head || !MayAccept(_targets.StateAt(f.depth)))) {
            continue;
          }
          const Region region{
            .block = label != kNoLabel ? _trie->SpanOf(f.run, f.it.Node()).seps
                                       : f.end,
            .base = f.depth,
            .hi = label != kNoLabel ? static_cast<int32_t>(label) : -1,
          };
          bool entered = false;
          if (exact) {
            entered = EnterRegion(region, _bound, f.depth);
          } else if (head) {
            entered = EnterRegion(region, PathTo(f.depth), f.depth);
          } else {
            _path.resize(f.depth);
            _path.push_back(static_cast<byte_type>(f.from));
            entered = EnterRegion(region, _path, f.depth);
            _path.resize(f.depth);
          }
          if (entered) {
            return true;
          }
          continue;
        }
        case Stage::kChild: {
          if (!f.open && !f.bounded) {
            const auto level = static_cast<uint32_t>(_frames.size() - 1);
            Level top{
              .up = nullptr,
              .node = f.node,
              .run = f.run,
              .seps = f.seps,
              .end = f.end,
              .known = true,
            };
            auto it = f.it;
            if (Probe(level, f.depth, it, f.live, top)) {
              if (_in_region) {
                return true;
              }
              continue;
            }
            _frames[level].stage = Stage::kAbove;
            continue;
          }
          const uint32_t label = f.it.Label();
          if (label > f.live.hi) {
            f.stage = Stage::kAbove;
            continue;
          }
          const uint32_t child = f.it.Node();
          const bool exact = f.bounded && label == _bound[f.depth];
          f.bounded = false;
          f.head = false;
          f.it.Next();
          f.from = label + 1;
          f.stage = f.open ? Stage::kGap : Stage::kChild;
          const auto spot = _trie->SpotOf(f.run, child);
          const uint32_t seps = spot.seps;
          const uint32_t end = spot.end;
          const uint32_t block = seps + (_trie->Separator(spot) ? 1 : 0);
          SDB_ASSERT(f.it.Label() != kNoLabel || end == f.end);
          if (Pruned(seps, end)) {
            continue;
          }
          const auto next =
            _a->Step(_targets.StateAt(f.depth), static_cast<byte_type>(label));
          if (!A::Alive(next)) {
            continue;
          }
          const uint32_t depth = f.depth;
          const uint32_t base = depth + 1;
          const bool bounded = exact && _bound.size() > base;
          _targets.SetState(base, next);
          _path.resize(depth);
          _path.push_back(static_cast<byte_type>(label));
          const bool edge = _trie->Edged(child);
          const bool leaf = _trie->Leaf(child);
          if (!edge && (leaf || InOneBlock(seps, end))) {
            if (!leaf || _trie->Open(child) ||
                (!bounded && _trie->Terminal(child) && MayAccept(next))) {
              const Region region{
                .block = block,
                .base = base,
                .hi = -1,
              };
              if (EnterRegion(region,
                              bounded ? bytes_view{_bound} : PathTo(base),
                              base)) {
                return true;
              }
            }
            continue;
          }
          Frame frame{
            .node = child,
            .seps = seps,
            .base = base,
            .depth = base,
            .end = end,
            .first = 0,
            .from = 0,
            .stage = Stage::kEdge,
            .edged = Edged::kFree,
            .edge = edge,
            .open = false,
            .bounded = bounded,
            .head = false,
            .run = {.first = 0, .base = block},
          };
          if (!edge) {
            Init(frame);
          }
          _frames.push_back(frame);
          continue;
        }
        case Stage::kAbove: {
          if (!f.edge) {
            _frames.pop_back();
            if (!_frames.empty()) {
              _path.resize(_frames.back().depth);
            }
            continue;
          }
          f.stage = Stage::kPop;
          const auto edge = _trie->Edge(f.node);
          const Region region{.block = f.end, .base = f.base, .hi = -1};
          if (f.edged == Edged::kAbove) {
            if (EnterRegion(region, _bound, f.base)) {
              return true;
            }
            continue;
          }
          size_t at = f.base + edge.size();
          while (at != f.base && _path[at - 1] == 0xFF) {
            --at;
          }
          if (at == f.base) {
            continue;
          }
          _path.resize(at);
          ++_path[at - 1];
          if (EnterRegion(region, _path, std::min<size_t>(f.depth, at - 1))) {
            return true;
          }
          continue;
        }
        case Stage::kPop:
          _frames.pop_back();
          if (!_frames.empty()) {
            _path.resize(_frames.back().depth);
          }
          continue;
      }
    }
    return false;
  }

  const A* _a;
  const PrefixTrie* _trie;
  size_t _k;
  bool _by_literal;
  Position _position = Position::Before;
  TermAttr _term;
  typename A::PayloadType _payload{};
  mutable Cursor _cursor;
  BlockMasks<A> _masks;
  ColdPlan<A> _plan;
  PayAttr _pay;
  KeyFilter _filter;
  Targeter<A> _targets;
  containers::SmallVector<Frame, 32> _frames;
  bstring _path;
  bstring _bound;
  PaddedKey _probe;
  Region _region{};
  HoldingCursor _holding;
  uint32_t _at = 0;
  size_t _valid = 0;
  Cur _cur = Cur::kNone;
  Exit _exit = Exit::kNoTarget;
  bool _check = true;
  bool _in_region = false;
  bool _prunes = false;
  BlockRange _blocks;
  std::optional<Splits> _splits;
  uint32_t _every = 0;
  uint32_t _loads = std::numeric_limits<uint32_t>::max();
};

template<typename A>
SeekTermIterator::ptr Walk(const TermReaderImpl& field, const A& a) {
  return std::make_unique<AcceptorIterator<A>>(field, a);
}

}  // namespace

SeekTermIterator::ptr TermReaderImpl::iterator(const RegexpAcceptor& a) const {
  return Walk(*this, a);
}

SeekTermIterator::ptr TermReaderImpl::iterator(
  const LevenshteinAcceptor& a) const {
  return a.Visit([&](const auto& typed) { return Walk(*this, typed); });
}

SeekTermIterator::ptr TermReaderImpl::iterator(
  const LevenshteinPrefixAcceptor& a) const {
  return a.Visit([&](const auto& typed) { return Walk(*this, typed); });
}

SeekTermIterator::ptr TermReaderImpl::iterator(
  const RegexpConjunction& a) const {
  return Walk(*this, a);
}

SeekTermIterator::ptr TermReaderImpl::iterator(
  const FuzzyConjunction& a) const {
  return Walk(*this, a);
}

}  // namespace irs::term_dict
