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

#include "server/formats/csv/encoder.hpp"

#include "iresearch/utils/math/numeric_cast.hpp"

namespace duckdb {

void CsvWriteHeader(CsvQuoting quoting, char delimiter,
                    const std::vector<bool>& force_quote,
                    std::span<const Identifier> names,
                    message::Writer& writer) {
  for (idx_t i = 0; i < names.size(); i++) {
    if (i > 0) {
      writer.Write(std::string_view(&delimiter, 1));
    }
    auto& name = names[i];
    quoting.force = i < force_quote.size() && force_quote[i];
    const std::string_view text(name.c_str(), name.size());
    uint32_t size = 0;
    const auto quoted = CsvClassify(quoting, *quoting.specials, text, size);
    writer.Write(size, [&](uint8_t* data) {
      return NumericCast<size_t>(
        CsvWriteClassified(quoting, char_ptr_cast(data), text, quoted) -
        char_ptr_cast(data));
    });
  }
}

}  // namespace duckdb
