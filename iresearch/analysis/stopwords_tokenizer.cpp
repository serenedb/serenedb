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

#include "stopwords_tokenizer.hpp"

#include "iresearch/analysis/text/dict/stopwords_loader.hpp"
#include "iresearch/analysis/token_batch.hpp"
#include "iresearch/analysis/typed_tokenizer_impl.hpp"

namespace irs::analysis {

StopwordsTokenizer::StopwordsTokenizer(
  TrackedAllocator<> alloc,
  duckdb::shared_ptr<const StopwordSet> stopwords) noexcept
  : TypedTokenizer{alloc, kTraits}, _stopwords{std::move(stopwords)} {
  SDB_ASSERT(_stopwords);
}

Tokenizer::ptr StopwordsTokenizer::Make(const Options& opts,
                                        const MakeContext& ctx) {
  duckdb::unique_ptr<StopwordSet> stopwords{
    new (GlobalAccount()) StopwordSet{GlobalAccount(), opts.mask}};
  if (!opts.stopwords_path.empty()) {
    dict::LoadStopwords(*stopwords, opts.stopwords_path, ctx.alloc);
  }
  stopwords->ShrinkToFit();

  return MakeTrackedObject<StopwordsTokenizer>(
    ctx.alloc, StopwordSet::GetOrBuild(ctx.cache, std::move(stopwords)));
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
