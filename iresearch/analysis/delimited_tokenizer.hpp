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

#include <string>

#include "iresearch/utils/tracked.hpp"
#include "tokenizer.hpp"

namespace irs::analysis {

// an analyzer capable of breaking up delimited text into tokens as per
// RFC4180 (without starting new records on newlines)
class DelimitedTokenizer final : public TypedTokenizer<DelimitedTokenizer>,
                                 private util::Noncopyable {
 public:
  static constexpr std::string_view type_name() noexcept {
    return "split_text_csv";
  }

  // an empty delimiter splits per symbol with quote handling
  enum class Mode : uint8_t {
    Chars,
    Single,
    Multi,
  };

  struct Options {
    using Owner = DelimitedTokenizer;
    TrackedString delimiter{TrackedAllocator<char>{GlobalAccount()}};
  };
  static constexpr TokenTraits kTraits{.offsets = true, .keeps_ascii = true};
  static ptr Make(const Options& opts, const MakeContext& ctx);

  static duckdb::LogicalTypeId ResolveTermType(
    const Options& options, const duckdb::LogicalType& input) {
    const auto term_type = TextOrBytes(type_name(), input);
    return options.delimiter.empty() ? duckdb::LogicalTypeId::BLOB : term_type;
  }

  DelimitedTokenizer(TrackedAllocator<> alloc, std::string_view delimiter);

  auto PrepareBatch(BlockTraits) const { return std::tuple{_mode}; }

  template<TokenLayout Layout, Mode M>
  bool DoFill(duckdb::string_t value, TokenSink& sink);

 private:
  template<TokenLayout Layout>
  void FastFillValue(TokenSink& sink, const duckdb::string_t& value);
  template<TokenLayout Layout>
  void CharsFillValue(TokenSink& sink, const duckdb::string_t& value);
  template<TokenLayout Layout>
  void QuotedFillValue(TokenSink& sink, const duckdb::string_t& value,
                       size_t from);

  TrackedBstring _delim;
  Mode _mode;
};

extern template class TypedTokenizer<DelimitedTokenizer>;

}  // namespace irs::analysis
