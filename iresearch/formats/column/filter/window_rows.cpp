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

#include "iresearch/formats/column/filter/window_rows.hpp"

namespace irs {

bool ListsWindowRows(const duckdb::SelectionVector& sel, duckdb::idx_t count,
                     duckdb::idx_t span) {
  for (duckdb::idx_t i = 0; i < count; ++i) {
    const auto row = sel.get_index(i);
    if (row >= span || (i != 0 && sel.get_index(i - 1) >= row)) {
      return false;
    }
  }
  return true;
}

}  // namespace irs
