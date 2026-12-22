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

#include "server/network/pg/auth/ident_client.hpp"

#include <absl/strings/str_cat.h>

#include <array>
#include "server/network/stream.hpp"
#include "iresearch/utils/log/log.hpp"

namespace sdb::network::pg {
namespace {

constexpr uint16_t kIdentPort = 113;
constexpr size_t kIdentUsernameMax = 512;

bool IsBlank(char c) { return c == ' ' || c == '\t'; }

}  // namespace

std::string ParseIdentResponse(std::string_view response) {
  if (response.size() < 2 || response[response.size() - 2] != '\r') {
    return {};
  }
  auto pos = response.find_first_of(":\r");
  if (response[pos] != ':') {
    return {};
  }
  for (++pos; IsBlank(response[pos]); ++pos) {
  }
  const auto type_begin = pos;
  while (response[pos] != ':' && response[pos] != '\r' &&
         !IsBlank(response[pos])) {
    ++pos;
  }
  const auto type = response.substr(type_begin, pos - type_begin);
  while (IsBlank(response[pos])) {
    ++pos;
  }
  if (type != "USERID" || response[pos] != ':') {
    return {};
  }
  pos = response.find_first_of(":\r", pos + 1);
  if (response[pos] != ':') {
    return {};
  }
  for (++pos; IsBlank(response[pos]); ++pos) {
  }
  const auto end = response.find('\r', pos);
  return std::string{
    response.substr(pos, std::min(end - pos, kIdentUsernameMax))};
}

std::string QueryIdent(irs::network::IoExecutor& io,
                       const asio_ns::ip::tcp::endpoint& local,
                       const asio_ns::ip::tcp::endpoint& remote,
                       std::chrono::milliseconds timeout) {
  irs::network::Stream stream{io};
  if (timeout.count() > 0) {
    stream.SetTimeouts(timeout, irs::network::Clock::now() + timeout);
  }
  const auto host = remote.address().to_string();
  if (!stream.Connect({remote.address(), kIdentPort}, local.address())) {
    SDB_INFO(GENERAL, "could not connect to Ident server at address \"", host,
             "\", port ", kIdentPort, ": ", stream.Error());
    return {};
  }
  const auto query = absl::StrCat(remote.port(), ",", local.port(), "\r\n");
  const asio_ns::const_buffer piece{query.data(), query.size()};
  if (!stream.Write({&piece, 1})) {
    SDB_INFO(GENERAL, "could not send query to Ident server at address \"",
             host, "\", port ", kIdentPort, ": ", stream.Error());
    return {};
  }
  std::array<char, 80 + kIdentUsernameMax> response;
  const auto read = stream.ReadSome(response);
  if (read <= 0) {
    SDB_INFO(GENERAL,
             "could not receive response from Ident server at address \"", host,
             "\", port ", kIdentPort, ": ", stream.Error());
    return {};
  }
  const std::string_view text{response.data(), static_cast<size_t>(read)};
  auto user = ParseIdentResponse(text);
  if (user.empty()) {
    SDB_INFO(GENERAL, "invalidly formatted response from Ident server: \"",
             text, "\"");
  }
  return user;
}

}  // namespace sdb::network::pg
