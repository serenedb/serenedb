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

#include "server/catalog/tokenizer/geo_options.hpp"

#include "iresearch/analysis/geo_tokenizer.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

#include "magic_enum/magic_enum.hpp"

namespace sdb::pg::tokenizer_options {

void CheckGeoJsonType(std::string_view option, std::string_view value) {
  using Type = irs::analysis::GeoJsonTokenizer::Type;
  if (!magic_enum::enum_cast<Type>(value, magic_enum::case_insensitive)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("invalid value in \"", option, "\" parameter"),
                    ERR_HINT(kGeoJsonType.description));
  }
}

void CheckGeoJsonCoding(std::string_view option, std::string_view value) {
  using Coding = irs::analysis::GeoJsonTokenizer::Coding;
  const auto coding =
    magic_enum::enum_cast<Coding>(value, magic_enum::case_insensitive);
  if (!coding) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("invalid value in \"", option, "\" parameter"),
                    ERR_HINT(kGeoJsonCoding.description));
  }
}

}  // namespace sdb::pg::tokenizer_options
