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

#include "server/network/pg/bind_decoder.hpp"

#include <cstdint>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace sdb::network::pg {

std::vector<irs::pg::VarFormat> ParseBindFormats(irs::pg::WireReader& message) {
  const auto codes = message.Take(message.Read<uint16_t>() * sizeof(uint16_t));
  irs::pg::RequireRead(message, "Bind");
  std::vector<irs::pg::VarFormat> formats;
  formats.reserve(codes.size() / sizeof(uint16_t));
  for (size_t at = 0; at != codes.size(); at += sizeof(uint16_t)) {
    const auto code = absl::big_endian::Load16(codes.data() + at);
    if (code != 0 && code != 1) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                      ERR_MSG("invalid format code: ", code));
    }
    formats.push_back(code == 0 ? irs::pg::VarFormat::Text
                                : irs::pg::VarFormat::Binary);
  }
  return formats;
}

}  // namespace sdb::network::pg
