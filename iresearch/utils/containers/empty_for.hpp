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

#include <cstddef>

namespace irs::containers {

//! Empties a hash table that is filled again and again, for the next `elements`
//! ones. `clear` frees the memory of any table that isn't small, here only one
//! that is far too large for them goes
template<typename Table>
void EmptyFor(Table& table, size_t elements) {
  if (table.capacity() / 16 > elements) {
    table.clear();
  } else {
    table.erase(table.begin(), table.end());
  }
  table.reserve(elements);
}

}  // namespace irs::containers
