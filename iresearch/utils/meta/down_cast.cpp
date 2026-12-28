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

#include "iresearch/utils/meta/down_cast.hpp"

#include <absl/debugging/internal/demangle.h>
#include <absl/strings/str_cat.h>

#include "iresearch/utils/error/exception.hpp"

namespace irs::utils {

void ThrowWrongCast(const std::type_info& from, const std::type_info& to) {
  using absl::debugging_internal::DemangleString;
  throw duckdb::InternalException(
    absl::StrCat("Failed to cast ", DemangleString(from.name()), " to ",
                 DemangleString(to.name())));
}

}  // namespace irs::utils
