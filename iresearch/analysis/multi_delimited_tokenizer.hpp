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

#include "tokenizer.hpp"

namespace irs {
namespace analysis {

class MultiDelimitedTokenizer : private util::Noncopyable {
 public:
  struct Options {
    using Owner = MultiDelimitedTokenizer;
    std::vector<bstring> delimiters;
  };

  static duckdb::LogicalTypeId Terms(const Options& /*options*/,
                                     const duckdb::LogicalType& input) {
    return TextOrBytes(type_name(), input);
  }

  static constexpr std::string_view type_name() noexcept {
    return "split_by_delimiters";
  }

  static constexpr TokenTraits kTraits{.offsets = true, .stable = true};
  static Tokenizer::ptr Make(const Options& opts, const MakeContext& ctx);
};

}  // namespace analysis
}  // namespace irs
