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

#include "network/pg/radius_client.h"

#include <absl/base/internal/endian.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>

#include <array>
#include <chrono>
#include <cstring>
#include <iresearch/network/await.hpp>
#include <iresearch/network/stream.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/pg/scram.hpp>
#include <iresearch/utils/log.hpp>
#include <string>

namespace sdb::network::pg {
namespace {

constexpr uint16_t kDefaultPort = 1812;
constexpr std::string_view kDefaultIdentifier = "postgresql";
constexpr auto kTimeout = std::chrono::seconds{3};
constexpr size_t kHeader = 20;
constexpr size_t kVector = 16;
constexpr size_t kMaxValue = 253;
constexpr size_t kMaxPassword = 128;
constexpr size_t kMaxPacket = 4096;
constexpr uint8_t kAccessRequest = 1;
constexpr uint8_t kAccessAccept = 2;
constexpr uint8_t kAccessReject = 3;
constexpr uint8_t kUserName = 1;
constexpr uint8_t kUserPassword = 2;
constexpr uint8_t kServiceType = 6;
constexpr uint8_t kNasIdentifier = 32;
constexpr uint8_t kMessageAuthenticator = 80;
constexpr char kAuthenticateOnly[] = {0, 0, 0, 8};
constexpr char kZeros[kVector] = {};

using Digest = std::array<uint8_t, kVector>;

Digest Md5(std::string_view first, std::string_view second) {
  Digest digest;
  EVP_MD_CTX* context = EVP_MD_CTX_new();
  absl::Cleanup release = [&] { EVP_MD_CTX_free(context); };
  EVP_DigestInit_ex(context, EVP_md5(), nullptr);
  EVP_DigestUpdate(context, first.data(), first.size());
  EVP_DigestUpdate(context, second.data(), second.size());
  EVP_DigestFinal_ex(context, digest.data(), nullptr);
  return digest;
}

Digest HmacMd5(std::string_view key, std::string_view data) {
  Digest digest;
  HMAC(EVP_md5(), key.data(), static_cast<int>(key.size()),
       reinterpret_cast<const uint8_t*>(data.data()), data.size(),
       digest.data(), nullptr);
  return digest;
}

bool Matches(std::string_view received, const Digest& expected) {
  return irs::pg::ConstantTimeEqual(
    {reinterpret_cast<const uint8_t*>(received.data()), received.size()},
    expected);
}

void AddAttribute(std::string& packet, uint8_t type, std::string_view value) {
  packet.push_back(static_cast<char>(type));
  packet.push_back(static_cast<char>(value.size() + 2));
  packet.append(value);
}

std::string Request(const Digest& authenticator, std::string_view secret,
                    std::string_view identifier, std::string_view user,
                    std::string_view password) {
  const std::string_view vector{
    reinterpret_cast<const char*>(authenticator.data()), authenticator.size()};
  const auto hidden_size = (password.size() + kVector - 1) / kVector * kVector;
  std::string packet;
  packet.reserve(kHeader + 5 * 2 + kVector + sizeof(kAuthenticateOnly) +
                 user.size() + identifier.size() + hidden_size);
  packet.push_back(static_cast<char>(kAccessRequest));
  packet.push_back(vector[0]);
  packet.append(2, '\0');
  packet.append(vector);
  AddAttribute(packet, kMessageAuthenticator, {kZeros, kVector});
  AddAttribute(packet, kServiceType,
               {kAuthenticateOnly, sizeof(kAuthenticateOnly)});
  AddAttribute(packet, kUserName, user);
  AddAttribute(packet, kNasIdentifier, identifier);
  AddAttribute(packet, kUserPassword, password);
  const auto hidden = packet.size() - password.size();
  packet[hidden - 1] = static_cast<char>(hidden_size + 2);
  packet.resize(hidden + hidden_size, '\0');
  for (auto block = hidden; block < packet.size(); block += kVector) {
    const auto mask = Md5(
      secret, block == hidden
                ? vector
                : std::string_view{packet}.substr(block - kVector, kVector));
    for (size_t i = 0; i < kVector; ++i) {
      packet[block + i] ^= static_cast<char>(mask[i]);
    }
  }
  absl::big_endian::Store16(packet.data() + 2,
                            static_cast<uint16_t>(packet.size()));
  const auto mac = HmacMd5(secret, packet);
  std::memcpy(packet.data() + kHeader + 2, mac.data(), mac.size());
  return packet;
}

enum class Reply : uint8_t {
  Accept,
  Reject,
  Ignore,
};

Reply Check(std::string_view response, std::string_view request,
            std::string_view secret, std::string_view server,
            std::string_view user) {
  if (response.size() < kHeader) {
    SDB_INFO(GENERAL, "RADIUS response from ", server,
             " too short: ", response.size());
    return Reply::Ignore;
  }
  const auto length = absl::big_endian::Load16(response.data() + 2);
  if (length != response.size()) {
    SDB_INFO(GENERAL, "RADIUS response from ", server,
             " has corrupt length: ", length, " (actual length ",
             response.size(), ")");
    return Reply::Ignore;
  }
  if (response[1] != request[1]) {
    SDB_INFO(GENERAL, "RADIUS response from ", server,
             " is to a different request: ", static_cast<uint8_t>(response[1]),
             " (should be ", static_cast<uint8_t>(request[1]), ")");
    return Reply::Ignore;
  }
  std::string signed_part{response};
  signed_part.replace(4, kVector, request.substr(4, kVector));
  if (!Matches(response.substr(4, kVector), Md5(signed_part, secret))) {
    SDB_INFO(GENERAL, "RADIUS response from ", server,
             " has incorrect MD5 signature");
    return Reply::Ignore;
  }
  size_t mac = 0;
  for (auto at = kHeader; at + 2 <= response.size();) {
    const auto size = static_cast<uint8_t>(response[at + 1]);
    if (size < 2 || at + size > response.size()) {
      break;
    }
    if (static_cast<uint8_t>(response[at]) == kMessageAuthenticator &&
        size == kVector + 2) {
      mac = at + 2;
    }
    at += size;
  }
  if (mac == 0) {
    SDB_INFO(GENERAL, "RADIUS response from ", server,
             " has no Message-Authenticator");
    return Reply::Ignore;
  }
  signed_part.replace(mac, kVector, kZeros, kVector);
  if (!Matches(response.substr(mac, kVector), HmacMd5(secret, signed_part))) {
    SDB_INFO(GENERAL, "RADIUS response from ", server,
             " has incorrect Message-Authenticator");
    return Reply::Ignore;
  }
  switch (static_cast<uint8_t>(response[0])) {
    case kAccessAccept:
      return Reply::Accept;
    case kAccessReject:
      return Reply::Reject;
    default:
      SDB_INFO(GENERAL, "RADIUS response from ", server, " has invalid code (",
               static_cast<uint8_t>(response[0]), ") for user \"", user, "\"");
      return Reply::Ignore;
  }
}

enum class Outcome : uint8_t {
  Accept,
  Reject,
  Error,
};

Outcome Transact(irs::network::IoExecutor& io, std::string_view server,
                 uint16_t port, std::string_view secret,
                 std::string_view identifier, std::string_view user,
                 std::string_view password) {
  if (identifier.size() > kMaxValue) {
    SDB_INFO(GENERAL, "RADIUS identifier must not exceed ", kMaxValue,
             " bytes");
    return Outcome::Error;
  }
  asio_ns::ip::udp::resolver resolver{io.Context()};
  asio_ns::error_code resolve_ec;
  asio_ns::ip::udp::resolver::results_type endpoints;
  {
    duckdb::TaskScheduler::BlockingScope blocking;
    endpoints = resolver.resolve(server, absl::StrCat(port), resolve_ec);
  }
  if (resolve_ec || endpoints.empty()) {
    SDB_INFO(GENERAL, "could not translate RADIUS server name \"", server,
             "\" to address: ", resolve_ec.message());
    return Outcome::Error;
  }
  const auto target = endpoints.begin()->endpoint();
  Digest authenticator;
  if (!irs::pg::RandomBytes(authenticator)) {
    SDB_INFO(GENERAL, "could not generate random encryption vector");
    return Outcome::Error;
  }
  const auto request =
    Request(authenticator, secret, identifier, user, password);
  asio_ns::ip::udp::socket socket{io.Context()};
  asio_ns::error_code open_ec;
  socket.open(target.protocol(), open_ec);
  if (open_ec) {
    SDB_INFO(GENERAL, "could not create RADIUS socket: ", open_ec.message());
    return Outcome::Error;
  }
  asio_ns::error_code send_ec;
  socket.send_to(asio_ns::buffer(request), target, 0, send_ec);
  if (send_ec) {
    SDB_INFO(GENERAL, "could not send RADIUS packet: ", send_ec.message());
    return Outcome::Error;
  }
  const auto deadline = irs::network::Clock::now() + kTimeout;
  std::array<char, kMaxPacket> buffer;
  for (;;) {
    asio_ns::ip::udp::endpoint sender;
    const auto waited = irs::network::AwaitIo(
      socket.get_executor(),
      [&](auto&& handler) {
        socket.async_receive_from(asio_ns::buffer(buffer), sender,
                                  std::forward<decltype(handler)>(handler));
      },
      [&] {
        asio_ns::error_code ignored;
        socket.cancel(ignored);
      },
      deadline);
    if (waited.ec) {
      if (waited.timed_out) {
        SDB_INFO(GENERAL, "timeout waiting for RADIUS response from ", server);
      } else {
        SDB_INFO(GENERAL,
                 "could not read RADIUS response: ", waited.ec.message());
      }
      return Outcome::Error;
    }
    if (sender != target) {
      SDB_INFO(GENERAL, "RADIUS response from ", server,
               " was sent from incorrect address ",
               sender.address().to_string(), " port ", sender.port());
      continue;
    }
    switch (
      Check({buffer.data(), waited.bytes}, request, secret, server, user)) {
      case Reply::Accept:
        return Outcome::Accept;
      case Reply::Reject:
        return Outcome::Reject;
      case Reply::Ignore:
        break;
    }
  }
}

}  // namespace

bool RadiusLogin(irs::network::IoExecutor& io,
                 const hba::RadiusOptions& options, std::string_view user,
                 std::string_view password) {
  if (password.size() > kMaxPassword) {
    SDB_INFO(GENERAL,
             "RADIUS authentication does not support passwords longer than ",
             kMaxPassword, " characters");
    return false;
  }
  if (user.size() > kMaxValue) {
    SDB_INFO(GENERAL, "RADIUS user name must not exceed ", kMaxValue, " bytes");
    return false;
  }
  const auto pick = [](const auto& list, size_t i) -> const auto& {
    return list[list.size() == 1 ? 0 : i];
  };
  for (size_t i = 0; i < options.servers.size(); ++i) {
    const auto outcome =
      Transact(io, options.servers[i],
               options.ports.empty() ? kDefaultPort : pick(options.ports, i),
               pick(options.secrets, i),
               options.identifiers.empty() ? kDefaultIdentifier
                                           : pick(options.identifiers, i),
               user, password);
    if (outcome != Outcome::Error) {
      return outcome == Outcome::Accept;
    }
  }
  return false;
}

}  // namespace sdb::network::pg
