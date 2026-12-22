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

#include "server/network/pg/auth/scram_messages.hpp"

#include <absl/base/internal/endian.h>

#include <cstdint>

namespace sdb::network::pg {

SaslInitialResponse ParseSaslInitialResponse(std::string_view payload) {
  const auto end = payload.find('\0');
  if (end == 0 || end == std::string_view::npos ||
      payload.size() < end + 1 + sizeof(int32_t)) {
    return {};
  }
  const auto length =
    static_cast<int32_t>(absl::big_endian::Load32(payload.data() + end + 1));
  const auto data = payload.substr(end + 1 + sizeof(int32_t));
  if (length < 0 || static_cast<size_t>(length) != data.size()) {
    return {};
  }
  return {.mechanism = payload.substr(0, end), .data = data};
}

}  // namespace sdb::network::pg
