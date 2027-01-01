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

#include "iresearch/analysis/tokenizers/geo.hpp"

namespace sdb::pg::tokenizer_options {

void CheckGeoJsonType(std::string_view /*option*/, std::string_view value) {
  CheckEnumValue<irs::analysis::GeoJsonTokenizer::Type>(value, kGeoJsonType);
}

void CheckGeoJsonCoding(std::string_view /*option*/, std::string_view value) {
  CheckEnumValue<irs::analysis::GeoJsonTokenizer::Coding>(value,
                                                          kGeoJsonCoding);
}

}  // namespace sdb::pg::tokenizer_options
