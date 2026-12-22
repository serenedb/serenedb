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

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/utils/memory/default_init_allocator.hpp"

namespace irs {

double JaroSimilarity(std::string_view s1, std::string_view s2,
                      double score_cutoff = 0);

double JaroWinklerSimilarity(std::string_view s1, std::string_view s2,
                             double score_cutoff = 0);

class JaroPattern {
 public:
  explicit JaroPattern(std::string pattern);

  double Jaro(std::string_view text, double score_cutoff) const;

  double JaroWinkler(std::string_view text, double score_cutoff) const;

 private:
  std::u32string_view CodePointView() const noexcept;

  template<typename F>
  double Match(std::string_view text, F&& f) const;

  std::string _bytes;
  std::vector<uint64_t> _masks;
  ScratchVector<char32_t> _code_points;
  bool _ascii;
};

}  // namespace irs
