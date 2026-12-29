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

#include "server/network/auth/scram.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/numbers.h>
#include <absl/strings/resize_and_overwrite.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <openssl/evp.h>
#include <openssl/rand.h>

#include <array>
#include <cstring>
#include <iterator>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/hash/crypto.hpp"
#include "iresearch/utils/icu/normalizer.hpp"
#include "iresearch/utils/icu/properties.hpp"
#include "iresearch/utils/icu/utf8_character_utils.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"

namespace irs::pg {
namespace {

constexpr std::string_view kChannelBindingType = "tls-server-end-point";
constexpr size_t kServerNonceBytes = 18;

std::string Shown(char c) {
  if (c >= 0x21 && c <= 0x7e) {
    return absl::StrCat("'", std::string_view{&c, 1}, "'");
  }
  return absl::StrFormat("0x%02x", static_cast<unsigned char>(c));
}

SqlErrorData Malformed(std::string_view detail = {}) {
  return SQL_ERROR_DATA(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                        ERR_MSG("malformed SCRAM message"), ERR_DETAIL(detail));
}

std::string_view TakeValue(std::string_view& rest) {
  rest.remove_prefix(2);
  const auto end = rest.find(',');
  const auto value = rest.substr(0, end);
  rest.remove_prefix(end == std::string_view::npos ? rest.size() : end + 1);
  return value;
}

std::optional<std::string_view> TakeAttribute(std::string_view& rest, char name,
                                              SqlErrorData& error) {
  const char found = rest.empty() ? '\0' : rest.front();
  if (found != name) {
    error = Malformed(absl::StrCat("Expected attribute \"",
                                   std::string_view{&name, 1},
                                   "\" but found \"", Shown(found), "\"."));
    return std::nullopt;
  }
  if (rest.size() < 2 || rest[1] != '=') {
    error = Malformed(absl::StrCat("Expected character \"=\" for attribute \"",
                                   std::string_view{&name, 1}, "\"."));
    return std::nullopt;
  }
  return TakeValue(rest);
}

bool TakeAnyAttribute(std::string_view& rest, SqlErrorData& error) {
  const char name = rest.front();
  if (!absl::ascii_isalpha(static_cast<unsigned char>(name))) {
    error = Malformed(
      absl::StrCat("Attribute expected, but found invalid character \"",
                   Shown(name), "\"."));
    return false;
  }
  if (rest.size() < 2 || rest[1] != '=') {
    error = Malformed(absl::StrCat("Expected character \"=\" for attribute \"",
                                   std::string_view{&name, 1}, "\"."));
    return false;
  }
  TakeValue(rest);
  return true;
}

bool Printable(std::string_view nonce) {
  return absl::c_all_of(
    nonce, [](char c) { return c >= 0x21 && c <= 0x7e && c != ','; });
}

std::string Md5Password(std::string_view first, std::string_view second) {
  constexpr std::string_view kPrefix = "md5";
  Md5 hash;
  hash.Update(first);
  hash.Update(second);
  const auto digest = hash.Finish();
  std::string password;
  absl::StringResizeAndOverwrite(
    password, kPrefix.size() + 2 * digest.size(), [&](char* out, size_t size) {
      std::memcpy(out, kPrefix.data(), kPrefix.size());
      absl::BytesToHexStringInternal(digest.data(), out + kPrefix.size(),
                                     digest.size());
      return size;
    });
  return password;
}

std::optional<std::string_view> Attr(std::string_view message, char key) {
  size_t pos = 0;
  while (pos < message.size()) {
    size_t end = message.find(',', pos);
    if (end == std::string_view::npos) {
      end = message.size();
    }
    const auto field = message.substr(pos, end - pos);
    if (field.size() >= 2 && field[0] == key && field[1] == '=') {
      return field.substr(2);
    }
    pos = end + 1;
  }
  return std::nullopt;
}

}  // namespace

bool RandomBytes(std::span<uint8_t> out) {
  return RAND_bytes(out.data(), static_cast<int>(out.size())) == 1;
}

std::optional<std::string> Base64Decode(std::string_view text) {
  std::string out;
  if (!absl::Base64Unescape(text, &out)) {
    return std::nullopt;
  }
  return out;
}

bool ConstantTimeEqual(std::span<const uint8_t> a, std::span<const uint8_t> b) {
  if (a.size() != b.size()) {
    return false;
  }
  uint64_t diff = 0;
  size_t i = 0;
  for (; i + sizeof(diff) <= a.size(); i += sizeof(diff)) {
    uint64_t x;
    uint64_t y;
    std::memcpy(&x, a.data() + i, sizeof(x));
    std::memcpy(&y, b.data() + i, sizeof(y));
    diff |= x ^ y;
    asm volatile("" : "+r"(diff));
  }
  for (; i < a.size(); ++i) {
    diff |= a[i] ^ b[i];
    asm volatile("" : "+r"(diff));
  }
  return diff == 0;
}

namespace {

struct CodeRange {
  uint32_t first;
  uint32_t last;
};

constexpr CodeRange kNonAsciiSpaces[] = {
  {0x00A0, 0x00A0}, {0x1680, 0x1680}, {0x2000, 0x200B},
  {0x202F, 0x202F}, {0x205F, 0x205F}, {0x3000, 0x3000},
};

constexpr CodeRange kMappedToNothing[] = {
  {0x00AD, 0x00AD}, {0x034F, 0x034F}, {0x1806, 0x1806}, {0x180B, 0x180D},
  {0x200B, 0x200D}, {0x2060, 0x2060}, {0xFE00, 0xFE0F}, {0xFEFF, 0xFEFF},
};

constexpr CodeRange kProhibitedOutput[] = {
  {0x0000, 0x001F},   {0x007F, 0x00A0},    {0x0340, 0x0341},
  {0x06DD, 0x06DD},   {0x070F, 0x070F},    {0x1680, 0x1680},
  {0x180E, 0x180E},   {0x2000, 0x200F},    {0x2028, 0x202F},
  {0x205F, 0x2063},   {0x206A, 0x206F},    {0x2FF0, 0x2FFB},
  {0x3000, 0x3000},   {0xD800, 0xF8FF},    {0xFDD0, 0xFDEF},
  {0xFEFF, 0xFEFF},   {0xFFF9, 0xFFFF},    {0x1D173, 0x1D17A},
  {0x1FFFE, 0x1FFFF}, {0x2FFFE, 0x2FFFF},  {0x3FFFE, 0x3FFFF},
  {0x4FFFE, 0x4FFFF}, {0x5FFFE, 0x5FFFF},  {0x6FFFE, 0x6FFFF},
  {0x7FFFE, 0x7FFFF}, {0x8FFFE, 0x8FFFF},  {0x9FFFE, 0x9FFFF},
  {0xAFFFE, 0xAFFFF}, {0xBFFFE, 0xBFFFF},  {0xCFFFE, 0xCFFFF},
  {0xDFFFE, 0xDFFFF}, {0xE0001, 0xE0001},  {0xE0020, 0xE007F},
  {0xEFFFE, 0xEFFFF}, {0xF0000, 0x10FFFF},
};

bool In(std::span<const CodeRange> ranges, uint32_t code) {
  const auto after = absl::c_upper_bound(
    ranges, code,
    [](uint32_t c, const CodeRange& range) { return c < range.first; });
  return after != ranges.begin() && code <= std::prev(after)->last;
}

std::vector<CodeRange> BidiRanges(std::span<const std::string_view> classes) {
  std::vector<CodeRange> ranges;
  std::vector<duckdb::text::PropertyRange> found;
  for (const auto bidi_class : classes) {
    const bool known = duckdb::text::UnicodeProperties::Lookup(
      absl::StrCat("bc=", bidi_class), found);
    SDB_ASSERT(known);
    for (const auto& range : found) {
      ranges.push_back({range.first, range.last});
    }
  }
  absl::c_sort(ranges, [](const CodeRange& lhs, const CodeRange& rhs) {
    return lhs.first < rhs.first;
  });
  return ranges;
}

bool RightToLeft(uint32_t code) {
  static const auto kRanges =
    BidiRanges(std::array<std::string_view, 2>{"R", "AL"});
  return In(kRanges, code);
}

bool LeftToRight(uint32_t code) {
  static const auto kRanges = BidiRanges(std::array<std::string_view, 1>{"L"});
  return In(kRanges, code);
}

bool Decode(std::string_view text, size_t& at, uint32_t& code) {
  const auto size =
    utf8_utils::DecodeWellFormed(text.data() + at, text.size() - at, code);
  at += size;
  return size != 0;
}

std::optional<std::string> Prepare(std::string_view password) {
  std::string mapped;
  mapped.reserve(password.size());
  for (size_t at = 0; at != password.size();) {
    uint32_t code = 0;
    if (!Decode(password, at, code)) {
      return std::nullopt;
    }
    if (In(kNonAsciiSpaces, code)) {
      code = ' ';
    } else if (In(kMappedToNothing, code)) {
      continue;
    }
    char encoded[utf8_utils::kMaxCharSize];
    mapped.append(encoded, utf8_utils::FromChar32(code, encoded));
  }
  if (mapped.empty()) {
    return std::nullopt;
  }
  constexpr auto kForm = duckdb::text::NormalizationForm::NFKC;
  std::string prepared;
  prepared.resize_and_overwrite(
    duckdb::text::Normalizer::Utf8Bound(kForm, mapped.size()),
    [&](char* data, size_t) {
      return duckdb::text::Normalizer::Normalize(kForm, mapped, data);
    });
  bool right_to_left = false;
  bool left_to_right = false;
  std::optional<uint32_t> first;
  uint32_t last = 0;
  for (size_t at = 0; at != prepared.size();) {
    uint32_t code = 0;
    if (!Decode(prepared, at, code) || In(kProhibitedOutput, code) ||
        utf8_utils::CharGeneralCategory(code) ==
          utf8_utils::GeneralCategory('C', 'n')) {
      return std::nullopt;
    }
    if (!first) {
      first = code;
    }
    last = code;
    right_to_left = right_to_left || RightToLeft(code);
    left_to_right = left_to_right || LeftToRight(code);
  }
  if (right_to_left &&
      (left_to_right || !RightToLeft(*first) || !RightToLeft(last))) {
    return std::nullopt;
  }
  return prepared;
}

}  // namespace

std::string SaslPrep(std::string_view password) {
  if (absl::c_all_of(password, [](char c) {
        return absl::ascii_isascii(static_cast<unsigned char>(c));
      })) {
    return std::string{password};
  }
  auto prepared = Prepare(password);
  return prepared ? std::move(*prepared) : std::string{password};
}

ScramKey ScramHash(std::span<const uint8_t> data) {
  irs::Sha256 hash;
  hash.Update(std::as_bytes(data));
  return hash.Finish();
}

bool DeriveScramSecret(std::string_view password, std::span<const uint8_t> salt,
                       int iterations, ScramSecret& secret) {
  const auto prepared = SaslPrep(password);
  ScramKey salted{};
  if (PKCS5_PBKDF2_HMAC(prepared.data(), static_cast<int>(prepared.size()),
                        salt.data(), static_cast<int>(salt.size()), iterations,
                        EVP_sha256(), static_cast<int>(kScramKeyLen),
                        salted.data()) != 1) {
    return false;
  }
  secret.client_key = HmacSha256(salted, "Client Key");
  secret.stored_key = ScramHash(secret.client_key);
  secret.server_key = HmacSha256(salted, "Server Key");
  return true;
}

std::string BuildMd5Verifier(std::string_view username,
                             std::string_view password) {
  return Md5Password(password, username);
}

std::string BuildMd5Response(std::string_view stored_md5,
                             std::span<const uint8_t> salt) {
  return Md5Password(stored_md5.substr(3), AsChars(salt));
}

ScramClient::ScramClient(std::string_view password, std::string_view client_key,
                         std::string_view server_key)
  : _password{password}, _client_key{client_key}, _server_key{server_key} {}

std::optional<std::string> ScramClient::ClientFirst(bool bind_channel,
                                                    bool binding_supported,
                                                    std::string binding) {
  std::array<uint8_t, 18> raw{};
  if (!RandomBytes(raw)) {
    return std::nullopt;
  }
  _client_nonce = absl::Base64Escape(AsChars(raw));
  _client_first_bare = absl::StrCat("n=,r=", _client_nonce);
  _bound = bind_channel;
  if (bind_channel) {
    _gs2_header = "p=tls-server-end-point,,";
    _binding = std::move(binding);
  } else {
    _gs2_header = binding_supported ? "y,," : "n,,";
  }
  return absl::StrCat(_gs2_header, _client_first_bare);
}

std::optional<std::string> ScramClient::ServerFirst(
  std::string_view server_first, std::string& error) {
  if (server_first.empty()) {
    error = "malformed SCRAM message (empty message)";
    return std::nullopt;
  }
  const auto nonce = Attr(server_first, 'r');
  if (!nonce || !nonce->starts_with(_client_nonce)) {
    error = "invalid SCRAM response (nonce mismatch)";
    return std::nullopt;
  }
  const auto salt_text = Attr(server_first, 's');
  const auto salt = salt_text ? Base64Decode(*salt_text) : std::nullopt;
  if (!salt) {
    error = "malformed SCRAM message (invalid salt)";
    return std::nullopt;
  }
  const auto iterations_text = Attr(server_first, 'i');
  int iterations = 0;
  if (!iterations_text || !absl::SimpleAtoi(*iterations_text, &iterations) ||
      iterations <= 0) {
    error = "malformed SCRAM message (invalid iteration count)";
    return std::nullopt;
  }
  ScramSecret secret;
  if (_client_key.size() == kScramKeyLen &&
      _server_key.size() == kScramKeyLen) {
    std::memcpy(secret.client_key.data(), _client_key.data(), kScramKeyLen);
    std::memcpy(secret.server_key.data(), _server_key.data(), kScramKeyLen);
    secret.stored_key = ScramHash(secret.client_key);
  } else if (!DeriveScramSecret(_password, AsBytes(*salt), iterations,
                                secret)) {
    error = "could not calculate client proof";
    return std::nullopt;
  }
  const auto without_proof =
    absl::StrCat("c=", absl::Base64Escape(absl::StrCat(_gs2_header, _binding)),
                 ",r=", *nonce);
  const auto auth_message =
    absl::StrCat(_client_first_bare, ",", server_first, ",", without_proof);
  const auto signature = HmacSha256(secret.stored_key, auth_message);
  ScramKey proof{};
  for (size_t i = 0; i != kScramKeyLen; ++i) {
    proof[i] = secret.client_key[i] ^ signature[i];
  }
  _expected_server_signature = HmacSha256(secret.server_key, auth_message);
  return absl::StrCat(without_proof, ",p=", absl::Base64Escape(AsChars(proof)));
}

bool ScramClient::ServerFinal(std::string_view server_final,
                              std::string& error) {
  if (const auto failure = Attr(server_final, 'e')) {
    error =
      absl::StrCat("error received from server in SCRAM exchange: ", *failure);
    return false;
  }
  const auto signature_text = Attr(server_final, 'v');
  const auto signature =
    signature_text ? Base64Decode(*signature_text) : std::nullopt;
  if (!signature || !_expected_server_signature) {
    error = "malformed SCRAM message (invalid server signature)";
    return false;
  }
  if (!ConstantTimeEqual(AsBytes(*signature), *_expected_server_signature)) {
    error = "incorrect server signature";
    return false;
  }
  _finished = true;
  return true;
}

std::string_view ScramServer::Mechanisms() const noexcept {
  static constexpr char kPlus[] = "SCRAM-SHA-256-PLUS\0SCRAM-SHA-256\0";
  static constexpr char kPlain[] = "SCRAM-SHA-256\0";
  return _tls ? std::string_view{kPlus, sizeof(kPlus)}
              : std::string_view{kPlain, sizeof(kPlain)};
}

std::optional<std::string> ScramServer::ClientFirst(
  std::string_view mechanism, std::string_view message,
  absl::FunctionRef<std::string()> channel_binding) {
  const bool plus = mechanism == ScramClient::kMechanismPlus;
  if (mechanism != ScramClient::kMechanism && !(plus && _tls)) {
    _error = SQL_ERROR_DATA(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                            ERR_MSG("unsupported SASL mechanism: ", mechanism));
    return std::nullopt;
  }
  const auto flag_end = message.find(',');
  const auto header_end = flag_end == std::string_view::npos
                            ? std::string_view::npos
                            : message.find(',', flag_end + 1);
  if (header_end == std::string_view::npos) {
    _error = Malformed();
    return std::nullopt;
  }
  const auto flag = message.substr(0, flag_end);
  _binding = message.substr(0, header_end + 1);
  if (flag.starts_with("p=")) {
    if (!plus || flag.substr(2) != kChannelBindingType) {
      _error =
        SQL_ERROR_DATA(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                       ERR_MSG("unsupported SCRAM channel binding type"));
      return std::nullopt;
    }
    const auto data = channel_binding();
    if (data.empty()) {
      _error = SQL_ERROR_DATA(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                              ERR_MSG("channel binding data unavailable"));
      return std::nullopt;
    }
    _binding += data;
  } else if (flag == "n" || flag == "y") {
    if (plus) {
      _error = SQL_ERROR_DATA(
        ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
        ERR_MSG("SCRAM-SHA-256-PLUS selected without channel binding"));
      return std::nullopt;
    }
    if (flag == "y" && _tls) {
      _error = SQL_ERROR_DATA(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                              ERR_MSG("channel binding required"));
      return std::nullopt;
    }
  } else {
    _error = SQL_ERROR_DATA(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                            ERR_MSG("malformed SCRAM channel binding flag"));
    return std::nullopt;
  }
  if (header_end != flag_end + 1) {
    _error = SQL_ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                            ERR_MSG("authorization identity not supported"));
    return std::nullopt;
  }
  const auto bare = message.substr(header_end + 1);
  if (bare.starts_with('m')) {
    _error =
      SQL_ERROR_DATA(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                     ERR_MSG("client requires an unsupported SCRAM extension"));
    return std::nullopt;
  }
  auto rest = bare;
  if (!TakeAttribute(rest, 'n', _error)) {
    return std::nullopt;
  }
  const auto client_nonce = TakeAttribute(rest, 'r', _error);
  if (!client_nonce) {
    return std::nullopt;
  }
  if (!Printable(*client_nonce)) {
    _error = SQL_ERROR_DATA(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                            ERR_MSG("non-printable characters in SCRAM nonce"));
    return std::nullopt;
  }
  while (!rest.empty()) {
    if (!TakeAnyAttribute(rest, _error)) {
      return std::nullopt;
    }
  }
  std::array<uint8_t, kServerNonceBytes> server_nonce;
  if (!RandomBytes(server_nonce)) {
    _error = SQL_ERROR_DATA(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                            ERR_MSG("could not generate nonce"));
    return std::nullopt;
  }
  _client_first_bare = bare;
  _nonce =
    absl::StrCat(*client_nonce, absl::Base64Escape(AsChars(server_nonce)));
  _server_first =
    absl::StrCat("r=", _nonce, ",s=", absl::Base64Escape(_verifier.salt),
                 ",i=", _verifier.iterations);
  return _server_first;
}

ScramServer::Proof ScramServer::ClientFinal(std::string_view message,
                                            std::string& server_final) {
  auto rest = message;
  const auto binding_text = TakeAttribute(rest, 'c', _error);
  if (!binding_text) {
    return Proof::Malformed;
  }
  const auto nonce = TakeAttribute(rest, 'r', _error);
  if (!nonce) {
    return Proof::Malformed;
  }
  std::string_view without_proof;
  std::optional<std::string_view> proof_text;
  while (!proof_text) {
    if (rest.empty()) {
      _error = Malformed("Attribute expected, but found end of string.");
      return Proof::Malformed;
    }
    if (rest.front() != 'p') {
      if (!TakeAnyAttribute(rest, _error)) {
        return Proof::Malformed;
      }
      continue;
    }
    without_proof = message.substr(0, rest.data() - message.data() - 1);
    proof_text = TakeAttribute(rest, 'p', _error);
    if (!proof_text) {
      return Proof::Malformed;
    }
  }
  if (!rest.empty()) {
    _error = Malformed("Garbage found at the end of client-final-message.");
    return Proof::Malformed;
  }
  if (*nonce != _nonce) {
    _error = SQL_ERROR_DATA(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                            ERR_MSG("SCRAM nonce mismatch"));
    return Proof::Malformed;
  }
  const auto binding = Base64Decode(*binding_text);
  if (!binding || *binding != _binding) {
    _error =
      SQL_ERROR_DATA(ERR_CODE(_binding.starts_with('p')
                                ? ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION
                                : ERRCODE_PROTOCOL_VIOLATION),
                     ERR_MSG("SCRAM channel binding check failed"));
    return Proof::Malformed;
  }
  const auto proof = Base64Decode(*proof_text);
  if (!proof || proof->size() != kScramKeyLen) {
    _error = SQL_ERROR_DATA(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                            ERR_MSG("malformed SCRAM proof"));
    return Proof::Malformed;
  }
  const auto auth_message =
    absl::StrCat(_client_first_bare, ",", _server_first, ",", without_proof);
  const auto signature = HmacSha256(_verifier.stored_key, auth_message);
  for (size_t i = 0; i != kScramKeyLen; ++i) {
    _client_key[i] = static_cast<uint8_t>((*proof)[i]) ^ signature[i];
  }
  if (!ConstantTimeEqual(ScramHash(_client_key), _verifier.stored_key)) {
    return Proof::Invalid;
  }
  server_final = absl::StrCat("v=", absl::Base64Escape(AsChars(HmacSha256(
                                      _verifier.server_key, auth_message))));
  return Proof::Valid;
}

}  // namespace irs::pg
