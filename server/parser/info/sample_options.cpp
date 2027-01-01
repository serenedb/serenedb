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

#include "server/parser/info/sample_options.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/utils/serializer/deserializer.hpp"

namespace duckdb {

void SampleOptions::VerifySize(const Deserializer& deserializer) const {
  const auto& type = sample_size.type();
  if (type.id() !=
      (is_percentage ? LogicalTypeId::DOUBLE : LogicalTypeId::BIGINT)) {
    deserializer.ThrowInvalid(
      absl::StrCat("The size of a sample can't be of type ", type.ToString()));
  }
  const auto fits = [&](double size) {
    return size >= 0 && size <= (is_percentage ? 100.0 : MAX_SAMPLE_ROWS);
  };
  if (sample_size.IsNull() || !fits(sample_size.GetValue<double>())) {
    deserializer.ThrowInvalid(
      absl::StrCat("The size of a sample can't be ", sample_size.ToString()));
  }
}

}  // namespace duckdb
