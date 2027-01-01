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

#include <optional>
#include <string>
#include <string_view>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "server/formats/encoding/decode.hpp"

namespace duckdb {

std::optional<TextEncoding> CopyOutputEncoding(std::string_view name);

[[noreturn]] void ThrowNotInLatin1(std::string_view utf8);

class CopyEncoder {
 public:
  explicit CopyEncoder(TextEncoding encoding_p) : encoding(encoding_p) {}

  void Encode(std::string_view input, irs::TrackedString& out);

 private:
  void EncodeComplete(std::string_view data, irs::TrackedString& out) const;

  const TextEncoding encoding;
  std::string carry;
};

}  // namespace duckdb
