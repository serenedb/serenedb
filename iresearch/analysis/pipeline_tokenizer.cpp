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

#include "pipeline_tokenizer.hpp"

#include <absl/cleanup/cleanup.h>

#include <cstring>
#include <span>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/analysis/process_tokens.hpp"
#include "iresearch/analysis/token_batch.hpp"
#include "iresearch/analysis/tokenizer_config.hpp"
#include "iresearch/analysis/typed_tokenizer_impl.hpp"
#include "iresearch/utils/containers/stable_vector.hpp"
#include "iresearch/utils/misc.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs::analysis {
namespace {

class EmptyTokenizer final : public TypedTokenizer<EmptyTokenizer> {
 public:
  static constexpr std::string_view type_name() noexcept { return "empty"; }

  explicit EmptyTokenizer(TrackedAllocator<> alloc) noexcept
    : TypedTokenizer{alloc, TokenTraits{}} {}

  template<TokenLayout Layout>
  bool DoFill(duckdb::string_t, TokenSink&) const noexcept {
    return true;
  }
};

// Fan-out alone keeps the ramp: a child emitting dense positions has its
// increments rebased onto the parent stream, and a parent that emits
// nothing simply never commits. Only explicit child positions (stacked
// synonyms, ngrams) break it.
constexpr TokenTraits Chain(TokenTraits chain,
                            const TokenTraits& stage) noexcept {
  chain.keyword &= stage.keyword;
  chain.unique &= stage.unique;
  chain.offsets &= stage.offsets;
  chain.stable &= stage.stable;
  chain.keeps_ascii &= stage.keeps_ascii;
  chain.explicit_pos |= stage.explicit_pos;
  return chain;
}

template<typename Stages, typename TraitsOfStage>
TokenTraits ChainTraits(const Stages& stages, TraitsOfStage traits_of) {
  SDB_ASSERT(!stages.empty());
  auto traits = traits_of(stages.front());
  for (const auto& stage : std::span{stages}.subspan(1)) {
    traits = Chain(traits, traits_of(stage));
  }
  return traits;
}

struct LinkSpec {
  TokenExpander* expander;
  Tokenizer* terminal;
  bool dense;
  bool stable;
};

bool Dropped(size_t kept, const TokenizerOptions& stage) {
  return kept != 0 && TraitsOf(stage).keyword;
}

void AppendStage(containers::StableVector<TokenizerOptions>& stages,
                 TokenizerOptions stage) {
  if (!Dropped(stages.size(), stage)) {
    stages.emplace_back(std::move(stage));
  }
}

std::span<TokenizerOptions> StagesOf(TokenizerOptions& part) {
  if (auto* pipeline = std::get_if<PipelineTokenizer::Options>(&part.config)) {
    return {pipeline->children.begin(), pipeline->children.end()};
  }
  return {&part, 1};
}

void AppendStages(PipelineTokenizer::Options::Children& stages,
                  TokenizerOptions& part) {
  for (auto& stage : StagesOf(part)) {
    if (!Dropped(stages.size(), stage)) {
      stages.Append(std::move(stage));
    }
  }
  if (auto* pipeline = std::get_if<PipelineTokenizer::Options>(&part.config)) {
    stages.Absorb(std::move(pipeline->children));
  }
}

}  // namespace

PipelineTokenizer::PipelineTokenizer(TrackedAllocator<> alloc,
                                     Tokenizers options)
  : Tokenizer{alloc, ChainTraits(options,
                                 [](const Tokenizer::ptr& stage) {
                                   return stage->Traits();
                                 })},
    _pipeline{std::move(options)} {
  // One visit per stage: validate it against what the stage before it
  // produces and classify it into the segment being built.
  SDB_ASSERT(_pipeline.size() > 1);
  TrackedVector<uint32_t> offsets{Scratch()};
  TrackedVector<LinkSpec> specs{Scratch()};
  uint32_t segment_first = 0;
  bool segment_stable = true;
  bool producer_dense = true;
  bool producer_stable = false;
  bool head_keeps_ascii = false;
  TrackedVector<bool> filter_keeps_ascii{Scratch()};
  for (size_t i = 0; i < _pipeline.size(); ++i) {
    SDB_ASSERT(_pipeline[i]);
    auto& child = *_pipeline[i];
    const auto traits = child.Traits();
    if (traits.store) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("pipeline: stage ", i,
                " produces a per-document store blob, which a pipeline "
                "cannot deliver"));
    }
    _wanted_traits.ascii |= child.WantedBlockTraits().ascii;
    if (i == 0) {
      producer_dense = !traits.explicit_pos;
      producer_stable = traits.stable;
      head_keeps_ascii = traits.keeps_ascii;
    } else {
      _split_mixed_blocks |= child.WantedBlockTraits().ascii;
      if (auto* stage = dynamic_cast<TokenStage*>(&child)) {
        SDB_ASSERT(!traits.explicit_pos);
        _filters.push_back(stage);
        filter_keeps_ascii.push_back(traits.keeps_ascii);
        segment_stable &= traits.stable;
      } else {
        auto* expander = dynamic_cast<TokenExpander*>(&child);
        const bool first = specs.empty();
        offsets.push_back(segment_first);
        specs.push_back({expander, expander ? nullptr : &child,
                         first && producer_dense,
                         first && producer_stable && segment_stable});
        segment_first = static_cast<uint32_t>(_filters.size());
        segment_stable = true;
      }
    }
  }
  _front = _pipeline.front().get();
  _interpose = segment_first != _filters.size();
  if (_interpose) {
    const bool first = specs.empty();
    offsets.push_back(segment_first);
    specs.push_back({nullptr, nullptr, first && producer_dense,
                     first && producer_stable && segment_stable});
  }
  SDB_ASSERT(!specs.empty());
  _links = containers::Fixed<ChainSink>{
    _arena, specs.size(), std::piecewise_construct, [&](size_t i) {
      const auto& spec = specs[i];
      return std::tuple{Scratch(), spec.expander, spec.terminal, spec.dense,
                        spec.stable};
    }};
  for (size_t i = 0, n = _links.size(); i < n; ++i) {
    const uint32_t end =
      i + 1 == n ? static_cast<uint32_t>(_filters.size()) : offsets[i + 1];
    _links[i].SetFilters({_filters.data() + offsets[i], end - offsets[i]});
    bool filters_keep = true;
    for (uint32_t f = offsets[i]; f < end; ++f) {
      filters_keep = filters_keep && filter_keeps_ascii[f];
    }
    _links[i].SetAsciiPreservation(head_keeps_ascii && filters_keep);
  }
  _chain = _interpose ? _links.size() - 1 : _links.size();
  _head = &_links.front();
}

void PipelineTokenizer::BindLinks(TokenSink& sink, TokenLayout layout,
                                  bool column) {
  _bound_sink = &sink;
  _bound_layout = layout;
  _bound_column = column;
  const size_t chain = column ? _chain : _links.size();
  for (size_t i = 0; i < chain; ++i) {
    auto& out = i + 1 == chain ? sink : _links[i + 1].writer;
    _links[i].Bind(&out, layout, column || i + 1 != chain);
  }
  if (column && _interpose) {
    _links.back().Bind(nullptr, layout, false);
  }
}

void PipelineTokenizer::DiscardLinks() noexcept {
  for (auto& link : _links) {
    link.writer.Discard();
  }
}

const uint64_t* PipelineTokenizer::ChainSink::RunFilters(TokenBatch& batch) {
  if (_filters.empty()) {
    return nullptr;
  }
  std::memset(_valid, 0xFF, sizeof _valid);
  BatchCtx ctx{{.ascii = _ascii && _keeps_ascii}, _arena, _valid};
  bool all_kept = true;
  for (auto* stage : _filters) {
    all_kept &= stage->ProcessTokens(batch, ctx);
  }
  return all_kept ? nullptr : _valid;
}

void PipelineTokenizer::ChainSink::Consume(TokenBatch& batch, DocRuns runs) {
  SDB_ASSERT(_data || runs.size() <= 1);
  const uint64_t* valid = RunFilters(batch);
  if (_through) {
    PassThrough(batch, runs, valid);
  } else if (_expander) {
    ExpandBatch(batch, runs, valid);
  } else if (_terminal) {
    DriveTerminal(batch, runs, valid);
  } else {
    DeliverBatch(batch, runs, valid);
  }
  if (!_filters.empty()) {
    _arena.Rewind();
  }
}

void PipelineTokenizer::ChainSink::PassThrough(TokenBatch& batch, DocRuns runs,
                                               const uint64_t* valid) {
  if (!valid) {
    _through->Consume(batch, runs);
    return;
  }
  ResolveValues(
    [&](auto layout_tag, auto explicit_pos) IRS_FORCE_INLINE {
      Compact<layout_tag(), explicit_pos()>(batch, runs, valid);
    },
    _out_layout, !_in_dense);
  _through->Consume(batch, {{_cruns.get(), runs.size()}, runs.tail_open});
}

template<TokenLayout L, bool Explicit>
IRS_NO_INLINE void PipelineTokenizer::ChainSink::Compact(
  TokenBatch& batch, DocRuns runs, const uint64_t* valid) {
  constexpr bool kPositions = Explicit && L != TokenLayout::Terms;
  ChainPos pos = _pos;
  uint32_t dst = 0;
  uint32_t first = 0;
  for (size_t r = 0, n = runs.size(); r < n; ++r) {
    const auto run = runs[r];
    const uint32_t end = first + run.ntokens;
    const uint32_t run_dst = dst;
    if constexpr (kPositions) {
      if (run.doc != _open_doc) {
        pos.Bind(_in_dense);
        _open_doc = run.doc;
      }
    }
    for (uint32_t i = first; i < end; ++i) {
      [[maybe_unused]] uint32_t inc = 1;
      if constexpr (kPositions) {
        inc = pos.Observe(batch, i);
      }
      if (!IsValid(valid, i)) {
        if constexpr (kPositions) {
          pos.Skip(inc);
        }
        continue;
      }
      if (dst != i) {
        batch.terms[dst] = batch.terms[i];
        if constexpr (L == TokenLayout::TermsPosOffs) {
          batch.offs_start[dst] = batch.offs_start[i];
          batch.offs_end[dst] = batch.offs_end[i];
        }
      }
      if constexpr (kPositions) {
        batch.pos[dst] = pos.Commit(pos.Effective(inc));
      }
      ++dst;
    }
    _cruns[r] = {run.doc, dst - run_dst};
    first = end;
  }
  batch.count = dst;
  if constexpr (kPositions) {
    _pos = pos;
  }
}

void PipelineTokenizer::ChainSink::ExpandBatch(TokenBatch& batch, DocRuns runs,
                                               const uint64_t* valid) {
  uint32_t base = 0;
  for (size_t r = 0, n = runs.size(); r < n; ++r) {
    const auto run = runs[r];
    const uint32_t first = base;
    const uint32_t end = base + run.ntokens;
    base = end;
    const bool open_after = r + 1 == n && runs.tail_open;
    OpenRun(run.doc);
    _expander->ExpandTokens(
      batch, first, end, *_out,
      {_out_layout, {.ascii = _ascii && _keeps_ascii}, _value, &_pos, valid});
    if (!open_after) {
      CloseSource();
    }
  }
}

void PipelineTokenizer::ChainSink::DriveTerminal(TokenBatch& batch,
                                                 DocRuns runs,
                                                 const uint64_t* valid) {
  duckdb::UnifiedVectorFormat fmt;
  fmt.sel = duckdb::FlatVector::IncrementalSelectionVector();
  fmt.data = reinterpret_cast<duckdb::const_data_ptr_t>(batch.terms);
  fmt.physical_type = duckdb::PhysicalType::VARCHAR;
  if (valid) {
    fmt.validity = duckdb::ValidityMask{
      const_cast<uint64_t*>(valid), static_cast<duckdb::idx_t>(batch.count)};
  }
  _src = &batch;
  _src_runs = runs;
  _src_run = 0;
  _src_run_end = 0;
  _scan = 0;
  _cur_parent = kNoParent;
  _terminal->Fill(fmt, batch.count, doc_limits::min(), *_scratch,
                  {_out_layout, {.ascii = _ascii && _keeps_ascii}});
  _scratch->Finish();
  FinishSourceBatch(runs.tail_open);
  _src = nullptr;
}

void PipelineTokenizer::ChainSink::RebaseConsume(TokenBatch& batch,
                                                 DocRuns runs) {
  Resolve(_out_layout, [&]<TokenLayout L>() IRS_FORCE_INLINE {
    uint32_t base = 0;
    for (size_t r = 0, n = runs.size(); r < n; ++r) {
      const auto run = runs[r];
      const uint32_t first = base;
      const uint32_t end = base + run.ntokens;
      base = end;
      const auto parent = static_cast<uint32_t>(run.doc - doc_limits::min());
      if (parent != _cur_parent) {
        AdvanceToParent(parent);
      }
      RebaseRun<L>(batch, first, end, parent);
      _cur_parent = r + 1 == n && runs.tail_open ? parent : kNoParent;
    }
  });
}

template<TokenLayout L>
void PipelineTokenizer::ChainSink::RebaseRun(const TokenBatch& batch,
                                             uint32_t first, uint32_t end,
                                             uint32_t parent) {
  for (uint32_t i = first; i < end; ++i) {
    const auto term = batch.terms[i];
    const auto size = static_cast<uint32_t>(term.GetSize());
    if constexpr (L == TokenLayout::Terms) {
      _out->Emit<L>(_value, term.GetData(), size);
    } else {
      const uint32_t child_pos = _child_dense ? _cp.Last() + 1 : batch.pos[i];
      const uint32_t pos = _pos.Commit(_cp.Next(child_pos));
      if constexpr (L == TokenLayout::TermsPosOffs) {
        const Offs offs =
          RebaseOffs(_src->offs_start[parent], _src->offs_end[parent],
                     static_cast<uint32_t>(_src->terms[parent].GetSize()),
                     {batch.offs_start[i], batch.offs_end[i]});
        _out->Emit<L>(_value, term.GetData(), size, pos, offs);
      } else {
        _out->Emit<L>(_value, term.GetData(), size, pos);
      }
    }
  }
}

void PipelineTokenizer::ChainSink::SettleParent() {
  if (_cp._first) {
    _pos.Skip(_parent_inc);
    _cp._first = false;
  }
}

void PipelineTokenizer::ChainSink::AdvanceToParent(uint32_t parent) {
  if (_out_layout == TokenLayout::Terms) {
    while (true) {
      while (_scan >= _src_run_end) {
        NextSourceRun();
      }
      if (_scan++ == parent) {
        return;
      }
    }
  }
  SettleParent();
  while (true) {
    while (_scan >= _src_run_end) {
      NextSourceRun();
    }
    const uint32_t inc = _pos.Observe(*_src, _scan);
    if (_scan++ == parent) {
      _parent_inc = inc;
      _cp = ChildPos{_pos.Effective(inc)};
      return;
    }
    _pos.Skip(inc);
  }
}

void PipelineTokenizer::ChainSink::NextSourceRun() {
  SDB_ASSERT(_src_run < _src_runs.size());
  const auto run = _src_runs[_src_run++];
  _src_run_end += run.ntokens;
  OpenRun(run.doc);
}

void PipelineTokenizer::ChainSink::FinishSourceBatch(bool tail_open) {
  SettleParent();
  const uint32_t count = _src->count;
  while (_scan < count) {
    while (_scan >= _src_run_end) {
      NextSourceRun();
    }
    if (_out_layout != TokenLayout::Terms) {
      _pos.Skip(_pos.Observe(*_src, _scan));
    }
    ++_scan;
  }
  while (_src_run < _src_runs.size()) {
    NextSourceRun();
  }
  if (!tail_open && doc_limits::valid(_open_doc)) {
    CloseSource();
  }
}

void PipelineTokenizer::ChainSink::DeliverBatch(TokenBatch& batch, DocRuns runs,
                                                const uint64_t* valid) {
  ResolveValues(
    [&](auto layout_tag, auto has_drop, auto stable,
        auto dense) IRS_FORCE_INLINE {
      Deliver<layout_tag(), has_drop(), stable(), dense()>(batch, runs, valid);
    },
    _out_layout, static_cast<bool>(valid), _stable, _in_dense);
}

template<TokenLayout L, bool HasDrop, bool Stable, bool Dense>
IRS_NO_INLINE void PipelineTokenizer::ChainSink::Deliver(
  const TokenBatch& batch, DocRuns runs, const uint64_t* valid) {
  uint32_t base = 0;
  for (size_t r = 0, n = runs.size(); r < n; ++r) {
    const auto run = runs[r];
    const uint32_t first = base;
    const uint32_t end = base + run.ntokens;
    base = end;
    const bool open_after = r + 1 == n && runs.tail_open;
    OpenRun(run.doc);
    if constexpr (L == TokenLayout::Terms ||
                  (Dense && L == TokenLayout::TermsPos)) {
      _out->EmitTerms<L, Stable>(_value, batch, first, run.ntokens,
                                 HasDrop ? valid : nullptr);
    } else {
      ChainPos chain = _pos;
      for (uint32_t i = first; i < end; ++i) {
        const uint32_t inc = chain.Observe(batch, i);
        if constexpr (HasDrop) {
          if (!IsValid(valid, i)) {
            chain.Skip(inc);
            continue;
          }
        }
        const auto term = batch.terms[i];
        const uint32_t pos = chain.Commit(chain.Effective(inc));
        if constexpr (Stable) {
          if constexpr (L == TokenLayout::TermsPos) {
            _out->Emit<L>(term, pos);
          } else {
            _out->Emit<L>(term, pos,
                          Offs{batch.offs_start[i], batch.offs_end[i]});
          }
        } else {
          const auto size = static_cast<uint32_t>(term.GetSize());
          if constexpr (L == TokenLayout::TermsPos) {
            _out->Emit<L>(_value, term.GetData(), size, pos);
          } else {
            _out->Emit<L>(_value, term.GetData(), size, pos,
                          Offs{batch.offs_start[i], batch.offs_end[i]});
          }
        }
      }
      _pos = chain;
    }
    if (!open_after) {
      CloseSource();
    }
  }
}

Tokenizer::ptr PipelineTokenizer::Make(const Options& options,
                                       const MakeContext& ctx) {
  auto stages = CreateTokenizers(options.children, ctx.cache, ctx.alloc);
  if (stages.empty()) {
    return MakeTrackedObject<EmptyTokenizer>(ctx.alloc);
  }
  return MakeTrackedObject<PipelineTokenizer>(ctx.alloc, std::move(stages));
}

TokenTraits PipelineTokenizer::ResolveTraits(const Options& options) {
  if (options.children.empty()) {
    return {};
  }
  return ChainTraits(options.children, [](const TokenizerOptions& child) {
    return TraitsOf(child);
  });
}

TokenizerOptions PipelineTokenizer::Bind(Options def,
                                         const duckdb::LogicalType& input,
                                         BindContext& ctx) {
  if (def.children.empty()) {
    return {.config = std::move(def),
            .term_type = TextOrBytes(type_name(), input)};
  }
  containers::StableVector<TokenizerOptions> stages{GlobalAccount()};
  stages.reserve(def.children.size());
  duckdb::LogicalType stage_input = input;
  for (auto& child : def.children) {
    auto bound = BindConfig(std::move(child), stage_input, ctx);
    stage_input = duckdb::LogicalType{bound.term_type};
    AppendStage(stages, std::move(bound));
  }
  if (stages.size() == 1) {
    return std::move(stages.front());
  }
  return {.config = Options{.children = {std::from_range, stages}},
          .term_type = stage_input.id()};
}

TokenizerOptions PipelineTokenizer::Concat(TokenizerOptions lhs,
                                           TokenizerOptions rhs) {
  size_t kept = 0;
  for (const auto part : {StagesOf(lhs), StagesOf(rhs)}) {
    for (const auto& stage : part) {
      kept += !Dropped(kept, stage);
    }
  }
  if (kept == 1 && !std::holds_alternative<Options>(lhs.config)) {
    return lhs;
  }
  Options out{.children = Options::Children{kept}};
  AppendStages(out.children, lhs);
  AppendStages(out.children, rhs);
  if (kept == 1) {
    return std::move(out.children).TakeFront();
  }
  return {.config = std::move(out)};
}

void PipelineTokenizer::Fill(const duckdb::UnifiedVectorFormat& fmt,
                             uint32_t count, doc_id_t first_doc,
                             TokenSink& sink, FillCtx ctx) {
  if (&sink != _bound_sink || ctx.layout != _bound_layout || !_bound_column)
    [[unlikely]] {
    BindLinks(sink, ctx.layout, true);
  }
  auto& input = _chain == 0 ? sink : _head->writer;
  auto* const input_rejects = input.BindRejects(sink.Rejects());
  Finally unbind = [&]() noexcept { input.BindRejects(input_rejects); };
  const auto* data =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(fmt);
  ctx.traits = ComputeBlockTraits(fmt, count, data, _wanted_traits, ctx.traits);
  for (auto& link : _links) {
    link.BindColumn(fmt, data, first_doc);
  }
  _head->SetAscii(ctx.traits.ascii || _split_mixed_blocks);
  TokenConsumer* prev = nullptr;
  Finally restore = [&]() noexcept {
    if (!prev) {
      return;
    }
    sink.Discard();
    sink.Rebind(*prev);
    _links.back().SetThrough(nullptr);
  };
  absl::Cleanup discard = [&] { DiscardLinks(); };
  if (_interpose) {
    sink.Finish();
    prev = sink.Rebind(_links.back());
    _links.back().SetThrough(prev);
  }
  const auto drain = [&] {
    for (size_t i = 0; i < _chain; ++i) {
      _links[i].writer.Finish();
    }
    if (_interpose) {
      sink.Finish();
    }
  };
  if (ctx.traits.ascii || !_split_mixed_blocks) [[likely]] {
    _front->Fill(fmt, count, first_doc, input, ctx);
  } else {
    // Mixed block: a single non-ascii value would otherwise force every
    // value in it down the unicode path, so refine per value and drain the
    // chain whenever the fact flips.
    bool ascii = true;
    ForEachValidRow(fmt, count, [&](uint32_t i, uint32_t idx) {
      const auto value = data[idx];
      const auto traits = ComputeValueTraits(value, _wanted_traits, {});
      if (traits.ascii != ascii) {
        drain();
        ascii = traits.ascii;
        _head->SetAscii(ascii);
      }
      _front->Fill(value, first_doc + i, input, {ctx.layout, traits});
      return true;
    });
  }
  drain();
  std::move(discard).Cancel();
}

bool PipelineTokenizer::Fill(const duckdb::string_t& value, TokenSink& sink,
                             FillCtx ctx) {
  if (&sink != _bound_sink || ctx.layout != _bound_layout || _bound_column)
    [[unlikely]] {
    BindLinks(sink, ctx.layout, false);
  }
  ctx.traits = ComputeValueTraits(value, _wanted_traits, ctx.traits);
  for (auto& link : _links) {
    link.BindValue(value);
  }
  _head->SetAscii(ctx.traits.ascii);
  absl::Cleanup discard = [&] { DiscardLinks(); };
  if (!_front->Fill(value, doc_limits::min(), _head->writer, ctx)) {
    return false;
  }
  for (auto& link : _links) {
    link.writer.Finish();
  }
  std::move(discard).Cancel();
  return true;
}

bool PipelineTokenizer::Scan(const duckdb::string_t& value, ScanSink& sink,
                             BlockTraits known) {
  if (_links.size() != 1 || !_interpose) {
    return Tokenizer::Scan(value, sink, known);
  }
  if (&sink != _bound_sink || _bound_layout != TokenLayout::TermsPos ||
      _bound_column) [[unlikely]] {
    BindLinks(sink, TokenLayout::TermsPos, false);
  }
  const auto traits = ComputeValueTraits(value, _wanted_traits, known);
  _head->BindValue(value);
  _head->SetAscii(traits.ascii);
  auto& head = _head->writer;
  head.BeginScan(&sink);
  head.BeginValue(doc_limits::min(), value.GetSize());
  const bool ok = _front->Scan(value, head, traits);
  if (!ok) [[unlikely]] {
    head.RejectValue();
  }
  head.EndValue();
  if (!ok) [[unlikely]] {
    head.Discard();
    return false;
  }
  head.Finish();
  return true;
}

}  // namespace irs::analysis
