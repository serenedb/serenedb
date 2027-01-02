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

#include "iresearch/analysis/expand_tokens.hpp"
#include "iresearch/analysis/process_tokens.hpp"
#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/utils/compiler.hpp"

namespace irs::analysis {

template<typename Impl>
template<typename AppendValue>
bool TypedTokenizer<Impl>::FillValues(Impl& self,
                                      const duckdb::UnifiedVectorFormat& values,
                                      duckdb::idx_t offset, uint32_t count,
                                      doc_id_t doc, TokenSink& sink,
                                      FillCtx ctx, AppendValue&& append) {
  const auto* data =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(values);
  bool filled = false;
  ForEachValidRow(values, offset, count, [&](uint32_t, uint32_t idx) {
    const auto& value = data[idx];
    const auto traits =
      ComputeValueTraits(value, self.Impl::WantedBlockTraits(), ctx.traits);
    sink.BeginValue(doc, value.GetSize());
    const bool ok = DispatchFill(
      self, ctx.layout, traits,
      [&](auto layout_tag, auto... tags) IRS_FORCE_INLINE {
        return append.template operator()<decltype(layout_tag)::value,
                                          decltype(tags)::value...>(value);
      });
    if (!ok) [[unlikely]] {
      sink.RejectValue();
    }
    filled |= ok;
    sink.EndValue();
    return true;
  });
  return filled;
}

template<typename Impl>
template<typename Sink>
bool TypedTokenizer<Impl>::ScanWithProgress(const duckdb::string_t& value,
                                            Sink& sink, BlockTraits known) {
  auto* impl = static_cast<Impl*>(this);
  const auto traits =
    ComputeValueTraits(value, impl->Impl::WantedBlockTraits(), known);
  return DispatchTags(*impl, traits, [&](auto... tags) IRS_FORCE_INLINE {
    return impl
      ->template DoFill<TokenLayout::TermsPos, decltype(tags)::value...>(
        value, sink, sink.Progress());
  });
}

template<typename Impl>
void TypedTokenizer<Impl>::FillRow(const duckdb::UnifiedVectorFormat& values,
                                   duckdb::idx_t offset, uint32_t count,
                                   doc_id_t doc, TokenSink& sink, FillCtx ctx) {
  auto* impl = static_cast<Impl*>(this);
  FillValues(*impl, values, offset, count, doc, sink, ctx,
             [&]<TokenLayout Layout, auto... Tags>(duckdb::string_t value) {
               return impl->template DoFill<Layout, Tags...>(value, sink);
             });
}

template<typename Impl>
bool TypedTokenizer<Impl>::Fill(const duckdb::string_t& value, TokenSink& sink,
                                FillCtx ctx) {
  auto* impl = static_cast<Impl*>(this);
  ctx.traits =
    ComputeValueTraits(value, impl->Impl::WantedBlockTraits(), ctx.traits);
  return DispatchFill(
    *impl, ctx.layout, ctx.traits,
    [&](auto layout_tag, auto... tags) IRS_FORCE_INLINE {
      return impl->template DoFill<decltype(layout_tag)::value,
                                   decltype(tags)::value...>(value, sink);
    });
}

template<typename Impl>
void TypedTokenizer<Impl>::Fill(const duckdb::UnifiedVectorFormat& fmt,
                                uint32_t count, doc_id_t first_doc,
                                TokenSink& sink, FillCtx ctx) {
  auto* impl = static_cast<Impl*>(this);
  SDB_ASSERT(!impl->Traits().keyword || impl->Traits().unique);
  const auto* data =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(fmt);
  ctx.traits = ComputeBlockTraits(fmt, count, data,
                                  impl->Impl::WantedBlockTraits(), ctx.traits);
  DispatchFill(*impl, ctx.layout, ctx.traits,
               [&](auto layout_tag, auto... tags) IRS_FORCE_INLINE {
                 ForEachValidRow(
                   fmt, count, [&](uint32_t i, uint32_t idx) IRS_FORCE_INLINE {
                     sink.BeginValue(first_doc + i, data[idx].GetSize());
                     if (!impl->template DoFill<decltype(layout_tag)::value,
                                                decltype(tags)::value...>(
                           data[idx], sink)) [[unlikely]] {
                       sink.RejectValue();
                     }
                     sink.EndValue();
                     return true;
                   });
               });
}

template<typename Impl>
bool TypedTokenStage<Impl>::ProcessTokens(TokenBatch& batch, BatchCtx& ctx) {
  auto& impl = static_cast<Impl&>(*this);
  uint64_t* const valid = ctx.valid;
  duckdb::ArenaAllocator& arena = ctx.arena;
  SDB_ASSERT(valid);
  return DispatchFill(
    impl, TokenLayout::Terms, ctx.traits,
    [&](auto layout_tag, auto... tags) IRS_FORCE_INLINE {
      bool all_kept = true;
      for (uint32_t base = 0, n = batch.count; base < n; base += 64) {
        const auto end = std::min<uint32_t>(n, base + 64);
        uint64_t word = valid[base >> 6];
        uint64_t marks = 0;
        for (uint32_t i = base; i < end; ++i) {
          if (((word >> (i & 63)) & 1) == 0) {
            continue;
          }
          StageSink sink{&batch.terms[i], &arena};
          impl.template DoFill<layout_tag(), tags()...>(batch.terms[i], sink);
          marks |= static_cast<uint64_t>(!sink.Emitted()) << (i & 63);
        }
        if (marks != 0) {
          valid[base >> 6] = word & ~marks;
          all_kept = false;
        }
      }
      return all_kept;
    });
}

template<typename Impl>
void TypedTokenExpander<Impl>::ExpandTokens(const TokenBatch& batch,
                                            uint32_t first, uint32_t end,
                                            TokenSink& out, ExpandCtx ctx) {
  auto& impl = static_cast<Impl&>(*this);
  const uint64_t* const valid = ctx.valid;
  ChainPos pos = *ctx.pos;
  DispatchFill(impl, ctx.layout, ctx.traits,
               [&](auto layout_tag, auto... tags) IRS_FORCE_INLINE {
                 constexpr auto kLayout = layout_tag();
                 for (uint32_t i = first; i < end; ++i) {
                   uint32_t inc = 1;
                   if constexpr (kLayout != TokenLayout::Terms) {
                     inc = pos.Observe(batch, i);
                   }
                   if (valid && !IsValid(valid, i)) {
                     if constexpr (kLayout != TokenLayout::Terms) {
                       pos.Skip(inc);
                     }
                     continue;
                   }
                   Offs parent_offs{};
                   if constexpr (kLayout == TokenLayout::TermsPosOffs) {
                     parent_offs = {batch.offs_start[i], batch.offs_end[i]};
                   }
                   ExpandSink sink{&out, ctx.source, &pos,
                                   ChildPos{pos.Effective(inc)}, parent_offs};
                   impl.template DoFill<kLayout, tags()...>(batch.terms[i],
                                                            sink);
                   if constexpr (kLayout != TokenLayout::Terms) {
                     if (sink._cp._first) {
                       pos.Skip(inc);
                     }
                   }
                 }
               });
  *ctx.pos = pos;
}

}  // namespace irs::analysis
