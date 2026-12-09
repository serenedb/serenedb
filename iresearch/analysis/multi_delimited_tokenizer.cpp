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

#include "multi_delimited_tokenizer.hpp"

#include "iresearch/analysis/text/delim/split.hpp"
#include "iresearch/analysis/typed_tokenizer_impl.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace irs::analysis {

Tokenizer::ptr MultiDelimitedTokenizer::Make(const Options& opts,
                                             const MakeContext& ctx) {
  for (size_t i = 0; i < opts.delimiters.size(); ++i) {
    const auto view = opts.delimiters[i].AsBytesView();
    if (view.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("multi_delimited: empty delimiter"));
    }
    for (size_t j = 0; j < i; ++j) {
      const auto known = opts.delimiters[j].AsBytesView();
      if (view.starts_with(known) || known.starts_with(view)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("multi_delimited: delimiters must not be prefixes of one "
                  "another"));
      }
    }
  }
  containers::TrackedStrings delimiters{ctx.alloc};
  delimiters.Append(opts.delimiters);
  return delim::Make<MultiDelimitedTokenizer>(
    delimiters.empty()
      ? delim::DelimitersFinder{delim::NoDelimFinder{}}
      : delim::FinderFor<delim::DelimitersFinder>(std::move(delimiters)),
    ctx.alloc);
}

}  // namespace irs::analysis
