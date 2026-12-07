////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include "union_tokenizer.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>

#include <duckdb/common/vector/flat_vector.hpp>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/analysis/token_sinks.hpp"
#include "iresearch/analysis/tokenizer_config.hpp"
#include "iresearch/utils/owned.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs::analysis {

UnionTokenizer::UnionTokenizer(std::vector<Tokenizer*>&& options)
  : Tokenizer{kTraits} {
  for (size_t i = 0; i < options.size(); ++i) {
    SDB_ASSERT(options[i]);
    const auto traits = options[i]->Traits();
    if (traits.store) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("union: child ", i,
                              " produces a per-document store blob, which a "
                              "union cannot deliver"));
    }
  }
  _subs = std::exchange(options, {});
}

TokenizerOptions UnionTokenizer::Bind(Options def,
                                      const duckdb::LogicalType& input,
                                      BindContext& ctx) {
  if (def.children.empty()) {
    return {.config = std::move(def),
            .term_type = TextOrBytes(type_name(), input)};
  }
  auto term_type = duckdb::LogicalTypeId::VARCHAR;
  for (auto& child : def.children) {
    if (!child) {
      THROW_SQL_ERROR(ERR_MSG("union: null child analyzer config"));
    }
    BindChild(child, input, ctx);
    if (term_type != child->term_type) {
      term_type = duckdb::LogicalTypeId::BLOB;
    }
  }
  return {.config = std::move(def), .term_type = term_type};
}

Tokenizer::ptr UnionTokenizer::Make(const Options& options,
                                    const MakeContext& ctx) {
  auto subs = CreateTokenizers(options.children, ctx.cache);
  absl::Cleanup drop = [&] noexcept { DeleteEach(subs); };
  return std::make_unique<UnionTokenizer>(std::move(subs));
}

UnionTokenizer::~UnionTokenizer() {
  _state.Free(Allocator());
  DeleteEach(_subs);
}

void UnionTokenizer::SubTokens::Consume(TokenBatch& batch, DocRuns) {
  const auto count = batch.count;
  auto* const added = terms.Append(_arena.Account(), count);
  absl::c_copy(std::span{batch.terms, count}, added);
  for (uint32_t i = 0; i < count; ++i) {
    const auto size = added[i].GetSize();
    if (size <= duckdb::string_t::INLINE_LENGTH) [[likely]] {
      continue;
    }
    const auto* data = added[i].GetData();
    if (_val_begin && data >= _val_begin && data + size <= _val_end) {
      continue;
    }
    _interned = true;
    _sub_interned = true;
    added[i] = ArenaString(_arena, std::string_view{data, size});
  }
  auto* const out = pos.Append(_arena.Account(), count);
  if (_dense) {
    for (uint32_t i = 0; i < count; ++i) {
      out[i] = _dense_pos + 1 + i;
    }
    _dense_pos += count;
  } else {
    absl::c_copy(std::span{batch.pos, count}, out);
  }
}

void UnionTokenizer::CollectSubs(duckdb::string_t data) {
  if (_state.size() != _subs.size()) {
    _state.Resize(Allocator(), _subs.size());
    for (size_t k = 0; k < _subs.size(); ++k) {
      _state[k].dense = !_subs[k]->Traits().explicit_pos;
    }
  }
  _tokens.Reset();
  for (size_t k = 0; k < _subs.size(); ++k) {
    auto& sub = _state[k];
    sub.next = static_cast<uint32_t>(_tokens.terms.size());
    _tokens.Begin(sub.dense);
    _analyzer.Analyze(*_subs[k], data, _tokens);
    sub.end = static_cast<uint32_t>(_tokens.terms.size());
    sub.interned = _tokens.Interned();
  }
}

template<TokenLayout Layout>
void UnionTokenizer::EmitMerged(TokenSink& sink, duckdb::string_t raw) {
  const std::span<Sub> subs{_state.data(), _state.size()};
  const auto* const terms = _tokens.terms.data();
  const auto* const pos = _tokens.pos.data();
  const auto* const vbeg = raw.GetData();
  const auto* const vend = vbeg + raw.GetSize();
  for (;;) {
    uint32_t min_pos = std::numeric_limits<uint32_t>::max();
    for (const auto& sub : subs) {
      if (sub.next < sub.end && pos[sub.next] < min_pos) {
        min_pos = pos[sub.next];
      }
    }
    if (min_pos == std::numeric_limits<uint32_t>::max()) {
      return;
    }
    for (auto& sub : subs) {
      if (!sub.interned) [[likely]] {
        while (sub.next < sub.end && pos[sub.next] == min_pos) {
          sink.Emit<Layout>(terms[sub.next], min_pos);
          ++sub.next;
        }
        continue;
      }
      while (sub.next < sub.end && pos[sub.next] == min_pos) {
        const auto term = terms[sub.next];
        const auto size = static_cast<uint32_t>(term.GetSize());
        const auto* const data = term.GetData();
        if (size <= duckdb::string_t::INLINE_LENGTH ||
            (data >= vbeg && data + size <= vend)) {
          sink.Emit<Layout>(term, min_pos);
        } else {
          sink.Emit<Layout>(raw, data, size, min_pos);
        }
        ++sub.next;
      }
    }
  }
}

bool UnionTokenizer::Fill(const duckdb::string_t& value, TokenSink& sink,
                          FillCtx ctx) {
  CollectSubs(value);
  Resolve(ctx.layout, [&]<TokenLayout Layout>()
                        IRS_FORCE_INLINE { EmitMerged<Layout>(sink, value); });
  return true;
}

void UnionTokenizer::Fill(const duckdb::UnifiedVectorFormat& fmt,
                          uint32_t count, doc_id_t first_doc, TokenSink& sink,
                          FillCtx ctx) {
  const auto* data =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(fmt);
  Resolve(ctx.layout, [&]<TokenLayout Layout>() IRS_FORCE_INLINE {
    ForEachValidRow(fmt, count, [&](uint32_t i, uint32_t idx) IRS_FORCE_INLINE {
      sink.BeginValue(first_doc + i, data[idx].GetSize());
      CollectSubs(data[idx]);
      EmitMerged<Layout>(sink, data[idx]);
      sink.EndValue();
      return true;
    });
  });
}

}  // namespace irs::analysis
