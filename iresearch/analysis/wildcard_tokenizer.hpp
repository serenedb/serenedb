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

#include <tuple>
#include <vector>

#include "iresearch/analysis/ngram_tokenizer.hpp"
#include "iresearch/analysis/token_batch.hpp"
#include "iresearch/analysis/token_sinks.hpp"
#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/utils/containers/tracked_buffer.hpp"
#include "iresearch/utils/serializer.hpp"

namespace duckdb {

class SharedObjectCache;

}  // namespace duckdb
namespace irs::analysis {

struct TokenizerOptions;

class WildcardTokenizer final : public TypedTokenizer<WildcardTokenizer>,
                                private util::Noncopyable {
  using NGram = NGramTokenizer;

 public:
  template<typename Config>
  struct Fields {
    using Owner = WildcardTokenizer;
    std::unique_ptr<Config> base_analyzer;
    size_t ngram_size = 3;
  };
  using Options = Fields<TokenizerOptions>;
  static constexpr TokenTraits kTraits{.store = true};
  static Tokenizer::ptr Make(const Options& options, const MakeContext& ctx);

  static TokenizerOptions Bind(Options def, const duckdb::LogicalType& input,
                               BindContext& ctx);
  static duckdb::LogicalTypeId ResolvePatternTermType(
    const Options& options, duckdb::LogicalTypeId input);

  static constexpr std::string_view type_name() noexcept {
    return "generate_wildcard_ngrams";
  }

  static constexpr byte_type kBoundary{0xFF};

  WildcardTokenizer(Tokenizer::ptr base_analyzer, size_t ngram_size,
                    bool binary_terms = false);
  ~WildcardTokenizer() override;

  template<TokenLayout Layout, bool KnownAscii>
  bool DoFill(duckdb::string_t value, TokenSink& sink);

  bool FillTokens(std::span<const duckdb::string_t> tokens, TokenSink& sink,
                  FillCtx ctx) final;

  void FillRow(const duckdb::UnifiedVectorFormat& values, duckdb::idx_t offset,
               uint32_t count, doc_id_t doc, TokenSink& sink,
               FillCtx ctx) final;

  BlockTraits WantedBlockTraits() const noexcept final {
    return {.ascii = true};
  }

  std::tuple<bool> PrepareBatch(BlockTraits traits);

  void Bind(duckdb::ClientContext& ctx) final { _analyzer->Bind(ctx); }

  void Unbind() noexcept final { _analyzer->Unbind(); }

  bool BinaryTerms() const noexcept { return _binary_terms; }

  bool KeepsWholeValues() const noexcept;

  size_t MemoryUsage() const noexcept final {
    return _analyzer->MemoryUsage() + _sub_analyzer.MemoryUsage() +
           _terms.capacity() + _fill_bounds.capacity() * sizeof(uint32_t) +
           _ngram.MemoryUsage();
  }

  auto& ngram() noexcept { return _ngram; }

 private:
  template<TokenLayout Layout, bool KnownAscii>
  bool AppendValue(duckdb::string_t value, TokenSink& sink);

  template<TokenLayout Layout>
  void EmitEncoded(TokenSink& sink, size_t from, bool ascii);
  template<bool Identity, TokenLayout Layout>
  void EmitTerms(TokenSink& sink, size_t from);
  void StoreTerms(TokenSink& sink);
  template<bool Identity, TokenLayout Layout>
  void EmitTermGrams(TokenSink& sink, const byte_type* term, uint32_t size);

  Tokenizer::ptr _analyzer;
  NGram _ngram;
  containers::TrackedBuffer<byte_type> _terms;
  containers::TrackedBuffer<uint32_t> _fill_bounds;
  ValueAnalyzer _sub_analyzer{Allocator()};
  bool _base_keeps_ascii = false;
  bool _binary_terms = false;
};

extern template class TypedTokenizer<WildcardTokenizer>;

}  // namespace irs::analysis
