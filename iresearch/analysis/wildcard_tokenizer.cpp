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

#include "iresearch/analysis/wildcard_tokenizer.hpp"

#include <simdutf.h>

#include "iresearch/analysis/keyword_tokenizer.hpp"
#include "iresearch/analysis/text/classify/block_masks.hpp"
#include "iresearch/analysis/token_sinks.hpp"
#include "iresearch/analysis/tokenizer_config.hpp"
#include "iresearch/utils/bytes_utils.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"
#include "iresearch/utils/string.hpp"

namespace irs::analysis {

Tokenizer::ptr WildcardTokenizer::Make(const Bound& bound,
                                       const MakeContext& ctx) {
  const bool bytes = ctx.input == duckdb::LogicalTypeId::BLOB;
  const bool binary_terms = bound.base_analyzer ? bound.base_analyzer->terms ==
                                                    duckdb::LogicalTypeId::BLOB
                                                : bytes;
  Tokenizer::ptr base;
  if (bound.base_analyzer) {
    base = CreateTokenizer(*bound.base_analyzer, ctx.cache);
  }
  return std::make_unique<WildcardTokenizer>(std::move(base), bound.ngram_size,
                                             bytes, binary_terms);
}

BoundTokenizerOptions WildcardTokenizer::Bind(Options def,
                                              const duckdb::LogicalType& input,
                                              BindContext& ctx) {
  TextOrBytes(type_name(), input);
  Bound out{.ngram_size = def.ngram_size};
  if (def.base_analyzer) {
    out.base_analyzer = std::make_unique<BoundTokenizerOptions>(
      BindConfig(std::move(*def.base_analyzer), input, ctx));
  }
  return {.config = std::move(out), .terms = duckdb::LogicalTypeId::BLOB};
}

namespace {

constexpr byte_type kBoundary = WildcardTokenizer::kBoundary;

void AppendEncodedTerm(bstring& terms, duckdb::string_t term) {
  const size_t size = term.GetSize();
  if (size > std::numeric_limits<int32_t>::max()) [[unlikely]] {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                    ERR_MSG("generate_wildcard_ngrams: a ", size,
                            "-byte token exceeds the limit of ",
                            std::numeric_limits<int32_t>::max(), " bytes"));
  }
  const auto vlen = bytes_io<uint32_t>::vsize(static_cast<uint32_t>(size));
  const auto idx = terms.size();
  terms.resize_and_overwrite(
    idx + vlen + 1 + size + 1, [&](byte_type* p, size_t n) {
      auto* data = p + idx;
      WriteVarint<uint32_t>(static_cast<uint32_t>(size), data);
      *data++ = kBoundary;
      std::memcpy(data, term.GetData(), size);
      data[size] = kBoundary;
      return n;
    });
}

struct EncodeConsumer final : TokenConsumer {
  static constexpr TokenLayout kLayout = TokenLayout::Terms;

  explicit EncodeConsumer(bstring& terms) noexcept : terms{&terms} {}

  void Prepare(duckdb::string_t) noexcept {
    from = terms->size();
    ascii = true;
  }

  void Discard() noexcept { terms->resize(from); }

  void Consume(TokenBatch& batch, DocRuns) final {
    for (const auto& term : batch.Terms()) {
      AppendEncodedTerm(*terms, term);
      if (track_ascii) {
        ascii &= classify::IsAsciiValue(term.GetData(), term.GetSize());
      }
    }
  }

  bstring* terms;
  size_t from = 0;
  bool track_ascii = true;
  bool ascii = true;
};

}  // namespace

struct WildcardTokenizer::SubSink {
  explicit SubSink(bstring& terms) : consumer{terms} {}

  EncodeConsumer consumer;
  ValueAnalyzer analyzer;
};

WildcardTokenizer::~WildcardTokenizer() = default;

std::tuple<bool> WildcardTokenizer::PrepareBatch(BlockTraits traits) {
  if (!_sub_sink) {
    _sub_sink = std::make_unique<SubSink>(_terms);
  }
  return {traits.ascii};
}

template<TokenLayout Layout, bool KnownAscii>
bool WildcardTokenizer::AppendValue(duckdb::string_t raw, TokenSink& out) {
  auto& consumer = _sub_sink->consumer;
  consumer.track_ascii = !(KnownAscii && _base_stable);
  if (!_sub_sink->analyzer.Analyze(*_analyzer, raw, consumer,
                                   BlockTraits{.ascii = KnownAscii})) {
    return false;
  }
  EmitEncoded<Layout>(out, consumer.from, consumer.ascii);
  return true;
}

template<TokenLayout Layout, bool KnownAscii>
bool WildcardTokenizer::DoFill(duckdb::string_t raw, TokenSink& out) {
  _terms.clear();
  if (!AppendValue<Layout, KnownAscii>(raw, out)) {
    return false;
  }
  StoreTerms(out);
  return true;
}

bool WildcardTokenizer::FillTokens(std::span<const duckdb::string_t> tokens,
                                   TokenSink& sink, FillCtx ctx) {
  return DispatchFill(*this, ctx.layout, ctx.traits,
                      [&](auto layout_tag, auto ascii_tag) IRS_FORCE_INLINE {
                        _terms.clear();
                        bool ascii = true;
                        for (const auto& term : tokens) {
                          AppendEncodedTerm(_terms, term);
                          if constexpr (!ascii_tag()) {
                            ascii = ascii && classify::IsAsciiValue(
                                               term.GetData(), term.GetSize());
                          }
                        }
                        EmitEncoded<layout_tag()>(sink, 0, ascii);
                        StoreTerms(sink);
                        return true;
                      });
}

void WildcardTokenizer::FillRow(const duckdb::UnifiedVectorFormat& values,
                                duckdb::idx_t offset, uint32_t count,
                                doc_id_t doc, TokenSink& sink, FillCtx ctx) {
  _terms.clear();
  if (FillValues(
        *this, values, offset, count, doc, sink, ctx,
        [&]<TokenLayout Layout, bool KnownAscii>(duckdb::string_t value) {
          return AppendValue<Layout, KnownAscii>(value, sink);
        })) {
    StoreTerms(sink);
  }
}

template<TokenLayout Layout>
void WildcardTokenizer::EmitEncoded(TokenSink& sink, size_t from, bool ascii) {
  if (ascii || _bytes) {
    EmitTerms<true, Layout>(sink, from);
  } else {
    EmitTerms<false, Layout>(sink, from);
  }
}

void WildcardTokenizer::StoreTerms(TokenSink& sink) {
  if (!_terms.empty()) {
    sink.Store(_terms);
  }
}

template<bool Identity, TokenLayout Layout>
void WildcardTokenizer::EmitTermGrams(TokenSink& sink, const byte_type* term,
                                      uint32_t size) {
  const uint32_t* bounds = nullptr;
  uint32_t nsym = size;
  if constexpr (!Identity) {
    nsym = static_cast<uint32_t>(classify::BuildUtf8CpBounds(
      term, size,
      simdutf::validate_utf8(reinterpret_cast<const char*>(term) + 1, size - 2),
      _fill_bounds));
    bounds = _fill_bounds.data();
  }
  const auto n = static_cast<uint32_t>(_ngram.min_gram());
  const auto bnd = [&](uint32_t i) -> uint32_t {
    if constexpr (Identity) {
      return i;
    } else {
      return bounds[i];
    }
  };

  uint32_t count = nsym >= n ? nsym - n + 1 : 0;
  while (count < nsym && bnd(count) < size - 1) {
    ++count;
  }
  sink.EmitK<Layout>(
    count, size,
    [&](byte_type* mem) IRS_FORCE_INLINE { std::memcpy(mem, term, size); },
    [&](size_t s, byte_type*) IRS_FORCE_INLINE {
      const auto b0 = bnd(static_cast<uint32_t>(s));
      const auto b1 = bnd(std::min(static_cast<uint32_t>(s) + n, nsym));
      return EmitKSlot{b0, b1};
    });
}

template<bool Identity, TokenLayout Layout>
void WildcardTokenizer::EmitTerms(TokenSink& sink, size_t from) {
  const auto* it = _terms.data() + from;
  const auto* end = _terms.data() + _terms.size();
  while (it != end) {
    const auto size = vread<uint32_t>(it) + 2U;
    const auto* term = it;
    it += size;
    EmitTermGrams<Identity, Layout>(sink, term, size);
  }
}

WildcardTokenizer::WildcardTokenizer(Tokenizer::ptr base_analyzer,
                                     size_t ngram_size, bool bytes,
                                     bool binary_terms)
  : TypedTokenizer{kTraits},
    _analyzer{std::move(base_analyzer)},
    _ngram{NGramTokenizer::Options{
      ngram_size,
      ngram_size,
      false,
      NGramTokenizer::InputType::UTF8,
      {},
      {},
    }},
    _bytes{bytes},
    _binary_terms{binary_terms} {
  if (!_analyzer) {
    _analyzer = std::make_unique<KeywordTokenizer>();
  }
  _base_stable = _analyzer->Traits().stable;
}

bool WildcardTokenizer::KeepsWholeValues() const noexcept {
  return _analyzer->type() == irs::Type<KeywordTokenizer>::id();
}

template class TypedTokenizer<WildcardTokenizer>;

}  // namespace irs::analysis
