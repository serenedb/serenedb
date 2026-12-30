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

#include "iresearch/analysis/tokenizers/split_by_non_alpha.hpp"

#include <simdutf.h>

#include "iresearch/analysis/segment/split_fill.hpp"
#include "iresearch/analysis/typed_tokenizer_impl.hpp"

namespace irs::analysis {

Tokenizer::ptr SplitByNonAlphaTokenizer::Make(const Options& options,
                                              const MakeContext& ctx) {
  return std::make_unique<SplitByNonAlphaTokenizer>(
    options, ctx.input == duckdb::LogicalTypeId::BLOB);
}

SplitByNonAlphaTokenizer::SplitByNonAlphaTokenizer(Options opts,
                                                   bool reads_bytes) noexcept
  : TypedTokenizer{ResolveTraits(opts)},
    _options{opts},
    _reads_bytes{reads_bytes} {}

const char* SplitByNonAlphaTokenizer::ReplaceInvalidBytes(
  const duckdb::string_t& value) {
  const auto text = value.AsView();
  auto [error, at] =
    simdutf::validate_utf8_with_errors(text.data(), text.size());
  if (error == simdutf::error_code::SUCCESS) {
    return nullptr;
  }
  _valid.assign(text);
  while (error != simdutf::error_code::SUCCESS) {
    _valid[at++] = ' ';
    const auto rest = simdutf::validate_utf8_with_errors(_valid.data() + at,
                                                         _valid.size() - at);
    error = rest.error;
    at += rest.count;
  }
  return _valid.data();
}

bool SplitByNonAlphaTokenizer::Scan(const duckdb::string_t& value,
                                    ScanSink& sink, BlockTraits known) {
  return ScanWithProgress(value, sink, known);
}

template<TokenLayout Layout, Case C, SplitByNonAlphaTokenizer::Options::Chars W,
         bool KnownAscii, typename Progress>
bool SplitByNonAlphaTokenizer::DoFill(duckdb::string_t raw, TokenSink& sink,
                                      Progress progress) {
  using Chars = Options::Chars;
  if constexpr (W == Chars::Ascii) {
    words::SplitByNonAlphaFill<Layout, C, false>(raw, sink, progress);
  } else if constexpr (W == Chars::AsciiBytes) {
    words::SplitByNonAlphaFill<Layout, C, !KnownAscii>(raw, sink, progress);
  } else if constexpr (W == Chars::Whitespace) {
    words::SplitByNonSpaceFill<Layout, C, KnownAscii>(raw, sink, progress);
  } else {
    const char* valid_text = nullptr;
    if constexpr (!KnownAscii) {
      valid_text = _reads_bytes ? ReplaceInvalidBytes(raw) : nullptr;
    }
    words::SplitByNonAlnumFill<Layout, C, W == Chars::Letters, KnownAscii>(
      raw, valid_text, sink, progress);
  }
  return true;
}

template class TypedTokenizer<SplitByNonAlphaTokenizer>;

}  // namespace irs::analysis
