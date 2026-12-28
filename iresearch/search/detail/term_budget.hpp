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

#include "iresearch/formats/term_reader.hpp"
#include "iresearch/search/detail/term_predicate.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/utils/string.hpp"

namespace irs {

class TermBudget {
 public:
  TermBudget(const PrepareContext& ctx, uint64_t rows) noexcept;

  void Read(const TermReader& reader, bytes_view from, bytes_view to,
            const TermPredicate* accepts);

  void Spend(const TermReader& reader, double read, double matched) noexcept;

  bool Exceeded() const noexcept;

 private:
  double _rows;
  double _rows_to_check;
  double _rows_wanted;
  double _workers;
  double _spent = 0;
  double _matched_rows = 0;
};

}  // namespace irs
