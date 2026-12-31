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

#include "server/catalog/compression.hpp"

#include <absl/strings/match.h>

#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace sdb::catalog {

std::string_view NameOf(irs::Compression compression) noexcept {
  switch (compression) {
    case irs::Compression::Default:
      return "default";
    case irs::Compression::Compact:
      return "compact";
    case irs::Compression::None:
      return "none";
  }
  SDB_UNREACHABLE();
}

irs::Compression CompressionNamed(std::string_view name) {
  for (const auto known :
       {irs::Compression::Default, irs::Compression::Compact}) {
    if (absl::EqualsIgnoreCase(name, NameOf(known))) {
      return known;
    }
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("invalid compression method \"", name, "\""),
                  ERR_HINT("Use default or compact."));
}

}  // namespace sdb::catalog
