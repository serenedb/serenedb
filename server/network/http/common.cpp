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

#include "server/network/http/common.hpp"

#include <cstring>

#include "iresearch/utils/error/errcodes.hpp"

namespace sdb::network::http {

HttpStatus StatusOf(int errcode) noexcept {
  switch (errcode) {
    case ERRCODE_UNDEFINED_TABLE:
      return HttpStatus::NotFound;
    case ERRCODE_UNIQUE_VIOLATION:
      return HttpStatus::Conflict;
    case ERRCODE_INSUFFICIENT_PRIVILEGE:
      return HttpStatus::Forbidden;
    case ERRCODE_TOO_MANY_CONNECTIONS:
      return HttpStatus::TooManyRequests;
    default:
      break;
  }
  switch (ERRCODE_TO_CATEGORY(errcode)) {
    case ERRCODE_FEATURE_NOT_SUPPORTED:
    case ERRCODE_CARDINALITY_VIOLATION:
    case ERRCODE_DATA_EXCEPTION:
    case ERRCODE_INTEGRITY_CONSTRAINT_VIOLATION:
    case ERRCODE_DEPENDENT_PRIVILEGE_DESCRIPTORS_STILL_EXIST:
    case ERRCODE_UNDEFINED_DATABASE:
    case ERRCODE_UNDEFINED_SCHEMA:
    case ERRCODE_SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION:
    case ERRCODE_WITH_CHECK_OPTION_VIOLATION:
    case ERRCODE_PROGRAM_LIMIT_EXCEEDED:
    case ERRCODE_PLPGSQL_ERROR:
      return HttpStatus::BadRequest;
    case ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION:
      return HttpStatus::Forbidden;
    case ERRCODE_CONNECTION_EXCEPTION:
    case ERRCODE_TRANSACTION_ROLLBACK:
    case ERRCODE_INSUFFICIENT_RESOURCES:
    case ERRCODE_OPERATOR_INTERVENTION:
    case ERRCODE_SYSTEM_ERROR:
      return HttpStatus::ServiceUnavailable;
    default:
      return HttpStatus::InternalError;
  }
}

std::string SqlLiteral(std::string_view text) {
  std::string out;
  out.reserve(text.size() + 2);
  out.push_back('\'');
  for (const char c : text) {
    if (c == '\'') {
      out.push_back('\'');
    }
    out.push_back(c);
  }
  out.push_back('\'');
  return out;
}

std::string SqlIdentifier(std::string_view name) {
  std::string out;
  out.reserve(name.size() + 2);
  out.push_back('"');
  for (const char c : name) {
    if (c == '"') {
      out.push_back('"');
    }
    out.push_back(c);
  }
  out.push_back('"');
  return out;
}

std::string FlattenBody(const message::SequenceView& body, size_t padding) {
  const size_t length = body.Size();
  std::string out;
  out.resize_and_overwrite(length + padding, [&](char* data, size_t size) {
    body.CopyTo(reinterpret_cast<uint8_t*>(data));
    std::memset(data + length, 0, padding);
    return size;
  });
  return out;
}

}  // namespace sdb::network::http
