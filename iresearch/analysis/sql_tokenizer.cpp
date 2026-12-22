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

#include "sql_tokenizer.hpp"

#include <algorithm>
#include <iresearch/common/vector/list_vector.hpp>
#include <iresearch/common/vector/unified_vector_format.hpp>
#include <memory>
#include <utility>

#include "iresearch/analysis/token_type.hpp"
#include "iresearch/analysis/tokenizer_config.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/dispatch.hpp"

namespace irs::analysis {
namespace {

constexpr uint32_t kBatch = SqlCall::kBatch;

duckdb::LogicalType TokensOf(const duckdb::LogicalType& type) {
  const auto id = type.id();
  const auto term = ResolveTokenType(type);
  if (id != duckdb::LogicalTypeId::ARRAY &&
      ElementType(type).id() == term.id()) {
    return type;
  }
  const bool list =
    id == duckdb::LogicalTypeId::LIST || id == duckdb::LogicalTypeId::ARRAY;
  return list ? duckdb::LogicalType::LIST(term) : term;
}

template<TokenLayout Layout>
void EmitTerm(TokenSink& sink, const duckdb::string_t& term) {
  sink.Emit<Layout>(term.GetData(), static_cast<uint32_t>(term.GetSize()));
}

struct ResultRows {
  explicit ResultRows(const duckdb::Vector& result) {
    result.ToUnifiedFormat(rows);
    if (result.GetType().id() != duckdb::LogicalTypeId::LIST) {
      terms = duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(rows);
      return;
    }
    entries = duckdb::UnifiedVectorFormat::GetData<duckdb::list_entry_t>(rows);
    duckdb::ListVector::GetChild(result).ToUnifiedFormat(elements);
    terms = duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(elements);
  }

  bool Valid(uint32_t row) const {
    return rows.validity.RowIsValid(rows.sel->get_index(row));
  }

  template<TokenLayout Layout>
  void Emit(uint32_t row, TokenSink& sink) const {
    const auto idx = rows.sel->get_index(row);
    if (!rows.validity.RowIsValid(idx)) {
      return;
    }
    if (!entries) {
      EmitTerm<Layout>(sink, terms[idx]);
      return;
    }
    const auto entry = entries[idx];
    for (duckdb::idx_t k = 0; k < entry.length; ++k) {
      const auto element = elements.sel->get_index(entry.offset + k);
      if (elements.validity.RowIsValid(element)) {
        EmitTerm<Layout>(sink, terms[element]);
      }
    }
  }

  duckdb::UnifiedVectorFormat rows;
  duckdb::UnifiedVectorFormat elements;
  const duckdb::string_t* terms = nullptr;
  const duckdb::list_entry_t* entries = nullptr;
};

bool Accepted(const duckdb::UnifiedVectorFormat& verdicts, uint32_t row) {
  const auto idx = verdicts.sel->get_index(row);
  return verdicts.validity.RowIsValid(idx) &&
         duckdb::UnifiedVectorFormat::GetData<bool>(verdicts)[idx];
}

}  // namespace

SqlTokenizer::SqlTokenizer(const Options& options, const MakeContext& ctx)
  : Tokenizer{ResolveTraits(options)},
    _expression{options.bound},
    _input{ctx.input} {
  SDB_ASSERT(_expression);
}

Tokenizer::ptr SqlTokenizer::Make(const Options& options,
                                  const MakeContext& ctx) {
  return std::make_unique<SqlTokenizer>(options, ctx);
}

TokenizerOptions SqlTokenizer::Bind(Options def,
                                    const duckdb::LogicalType& input,
                                    BindContext& ctx) {
  auto bound = ctx.bind_sql(type_name(), def.expression,
                            duckdb::LogicalType{TextOrBytes(type_name(), input)},
                            TokensOf);
  def.list = bound.type.id() == duckdb::LogicalTypeId::LIST;
  const auto term_type = ElementType(bound.type).id();
  def.bound = std::move(bound.expression);
  return {.config = std::move(def), .term_type = term_type};
}

void SqlTokenizer::Bind(duckdb::ClientContext& ctx) {
  _call = SqlCall::bind(ctx, *_expression, type_name(), _input);
}

bool SqlTokenizer::Fill(const duckdb::string_t& value, TokenSink& sink,
                        FillCtx ctx) {
  SDB_ASSERT(_call);
  auto& call = *_call;
  call.values[0] = value;
  call.Run(1);
  const ResultRows rows{call.result};
  if (!rows.Valid(0)) {
    return false;
  }
  Resolve(ctx.layout, [&]<TokenLayout Layout>()
                        IRS_FORCE_INLINE { rows.Emit<Layout>(0, sink); });
  return true;
}

void SqlTokenizer::Fill(const duckdb::UnifiedVectorFormat& fmt, uint32_t count,
                        doc_id_t first_doc, TokenSink& sink, FillCtx ctx) {
  SDB_ASSERT(ctx.layout != TokenLayout::TermsPosOffs);
  SDB_ASSERT(_call);
  auto& call = *_call;
  const auto* data =
    duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(fmt);
  Resolve(ctx.layout, [&]<TokenLayout Layout>() IRS_FORCE_INLINE {
    for (uint32_t base = 0; base < count; base += kBatch) {
      uint32_t staged = 0;
      ForEachValidRow(fmt, duckdb::idx_t{base}, std::min(kBatch, count - base),
                      [&](uint32_t i, uint32_t idx) {
                        call.values[staged] = data[idx];
                        call.rows[staged] = base + i;
                        ++staged;
                        return true;
                      });
      if (staged == 0) {
        continue;
      }
      call.Run(staged);
      const ResultRows rows{call.result};
      for (uint32_t v = 0; v < staged; ++v) {
        sink.BeginValue(first_doc + call.rows[v], 0);
        if (rows.Valid(v)) {
          rows.Emit<Layout>(v, sink);
        } else {
          sink.RejectValue();
        }
        sink.EndValue();
      }
    }
  });
}

SqlPredicate::SqlPredicate(std::string_view owner,
                           std::shared_ptr<BoundSqlExpression> expression,
                           duckdb::LogicalTypeId input)
  : _owner{owner}, _expression{std::move(expression)}, _input{input} {
  SDB_ASSERT(_expression);
}

void SqlPredicate::Bind(duckdb::ClientContext& ctx) {
  _call = SqlCall::bind(ctx, *_expression, _owner, _input);
}

bool SqlPredicate::Test(const duckdb::string_t& value) {
  SDB_ASSERT(_call);
  auto& call = *_call;
  call.values[0] = value;
  call.Run(1);
  duckdb::UnifiedVectorFormat verdicts;
  call.result.ToUnifiedFormat(verdicts);
  return Accepted(verdicts, 0);
}

bool SqlPredicate::Apply(const duckdb::string_t* terms, uint32_t count,
                         uint64_t* valid) {
  SDB_ASSERT(_call);
  auto& call = *_call;
  bool all_kept = true;
  uint32_t staged = 0;
  const auto flush = [&] {
    call.Run(staged);
    duckdb::UnifiedVectorFormat verdicts;
    call.result.ToUnifiedFormat(verdicts);
    for (uint32_t v = 0; v < staged; ++v) {
      if (!Accepted(verdicts, v)) {
        const uint32_t row = call.rows[v];
        valid[row >> 6] &= ~(uint64_t{1} << (row & 63));
        all_kept = false;
      }
    }
    staged = 0;
  };
  for (uint32_t i = 0; i < count; ++i) {
    if (((valid[i >> 6] >> (i & 63)) & 1) == 0) {
      continue;
    }
    call.values[staged] = terms[i];
    call.rows[staged] = i;
    if (++staged == kBatch) {
      flush();
    }
  }
  if (staged != 0) {
    flush();
  }
  return all_kept;
}

}  // namespace irs::analysis
