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

#include "iresearch/analysis/tokenizers/stopwords.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/escaping.h>

#include <string>
#include <string_view>
#include <vector>

#include "iresearch/analysis/dict/quoted_words.hpp"
#include "iresearch/analysis/dict/stopwords_loader.hpp"
#include "iresearch/analysis/token_batch.hpp"
#include "iresearch/analysis/typed_tokenizer_impl.hpp"

namespace irs::analysis {

StopwordsTokenizer::StopwordsTokenizer(
  std::shared_ptr<const StopwordSet> stopwords) noexcept
  : TypedTokenizer{kTraits}, _stopwords{std::move(stopwords)} {
  SDB_ASSERT(_stopwords);
}

namespace {

void AddQuotedWords(StopwordSet& stopwords, std::string_view text, bool hex) {
  if (hex) {
    std::string bytes;
    dict::ForEachQuotedWord(text, [&](std::string_view word) {
      if (!absl::HexStringToBytes(word, &bytes)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("invalid hex stopword"));
      }
      stopwords.Insert(bytes);
    });
    return;
  }
  std::vector<std::string_view> words;
  words.reserve(static_cast<size_t>(absl::c_count(text, ',')) + 1);
  dict::ForEachQuotedWord(
    text, [&](std::string_view word) { words.push_back(word); });
  stopwords.Reserve(words);
  for (const auto word : words) {
    stopwords.Insert(word);
  }
}

}  // namespace

Tokenizer::ptr StopwordsTokenizer::Make(const Options& opts,
                                        const MakeContext& ctx) {
  auto stopwords = std::make_unique<StopwordSet>(opts.mask);
  if (!opts.quoted_words.empty()) {
    AddQuotedWords(*stopwords, opts.quoted_words, opts.quoted_hex);
  }
  if (!opts.stopwords_path.empty()) {
    dict::ForEachStopword(opts.stopwords_path, [&](std::string_view word) {
      stopwords->Insert(word);
    });
  }
  stopwords->ShrinkToFit();

  return std::make_unique<StopwordsTokenizer>(
    StopwordSet::GetOrBuild(ctx.cache, std::move(stopwords)));
}

template<TokenLayout Layout, typename Sink>
bool StopwordsTokenizer::DoFill(const duckdb::string_t& raw, Sink& sink) {
  if (!_stopwords->Contains(raw)) {
    sink.template Emit<Layout>(raw);
  }
  return true;
}

template class TypedTokenizer<StopwordsTokenizer>;
template struct TypedTokenStage<StopwordsTokenizer>;

}  // namespace irs::analysis
