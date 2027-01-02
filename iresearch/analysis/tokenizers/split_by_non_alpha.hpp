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

#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/utils/serializer/serde.hpp"

namespace irs::analysis {

class SplitByNonAlphaTokenizer final
  : public TypedTokenizer<SplitByNonAlphaTokenizer>,
    private util::Noncopyable {
 public:
  static constexpr std::string_view type_name() noexcept {
    return "split_by_non_alpha";
  }

  struct Options {
    using Owner = SplitByNonAlphaTokenizer;
    enum class Chars : uint8_t {
      Ascii = 0,
      AsciiBytes,
      Alnum,
      Letters,
      Whitespace,
    };
    Case case_convert{Case::None};
    Chars chars{Chars::Ascii};
  };

  static TokenTraits ResolveTraits(const Options& opts) noexcept {
    return {.offsets = true,
            .stable = opts.case_convert == Case::None,
            .keeps_ascii = true};
  }

  static ptr Make(const Options& options, const MakeContext& ctx);

  explicit SplitByNonAlphaTokenizer(Options opts,
                                    bool reads_bytes = false) noexcept;

  BlockTraits WantedBlockTraits() const noexcept final {
    using enum Options::Chars;
    return {.ascii =
              _options.chars == Alnum || _options.chars == Letters ||
              (_options.chars != Ascii && _options.case_convert != Case::None)};
  }

  auto PrepareBatch(BlockTraits traits) const {
    return std::tuple{_options.case_convert, _options.chars, traits.ascii};
  }

  bool Scan(const duckdb::string_t& value, ScanSink& sink,
            BlockTraits known) final;

  template<TokenLayout Layout, Case C, Options::Chars W, bool KnownAscii,
           typename Progress = classify::NoProgress>
  bool DoFill(duckdb::string_t value, TokenSink& sink, Progress progress = {});

 private:
  const char* WithoutInvalidBytes(const duckdb::string_t& value);

  Options _options;
  bool _reads_bytes;
  std::string _valid;
};

extern template class TypedTokenizer<SplitByNonAlphaTokenizer>;

}  // namespace irs::analysis
namespace magic_enum {

template<>
constexpr customize::customize_t
customize::enum_name<irs::analysis::SplitByNonAlphaTokenizer::Options::Chars>(
  irs::analysis::SplitByNonAlphaTokenizer::Options::Chars value) noexcept {
  if (value ==
      irs::analysis::SplitByNonAlphaTokenizer::Options::Chars::AsciiBytes) {
    return "ascii_bytes";
  }
  return default_tag;
}

}  // namespace magic_enum
