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

#include "server/network/http/status.hpp"

#include "iresearch/utils/error/errcodes.hpp"

namespace sdb::network::http {

std::string_view StatusLine(HttpStatus status) noexcept {
  switch (status) {
    case HttpStatus::Continue:
      return "HTTP/1.1 100 Continue\r\n";
    case HttpStatus::SwitchingProtocols:
      return "HTTP/1.1 101 Switching Protocols\r\n";
    case HttpStatus::Processing:
      return "HTTP/1.1 102 Processing\r\n";
    case HttpStatus::EarlyHints:
      return "HTTP/1.1 103 Early Hints\r\n";
    case HttpStatus::Ok:
      return "HTTP/1.1 200 OK\r\n";
    case HttpStatus::Created:
      return "HTTP/1.1 201 Created\r\n";
    case HttpStatus::Accepted:
      return "HTTP/1.1 202 Accepted\r\n";
    case HttpStatus::NonAuthoritativeInformation:
      return "HTTP/1.1 203 Non-Authoritative Information\r\n";
    case HttpStatus::NoContent:
      return "HTTP/1.1 204 No Content\r\n";
    case HttpStatus::ResetContent:
      return "HTTP/1.1 205 Reset Content\r\n";
    case HttpStatus::PartialContent:
      return "HTTP/1.1 206 Partial Content\r\n";
    case HttpStatus::MultiStatus:
      return "HTTP/1.1 207 Multi-Status\r\n";
    case HttpStatus::AlreadyReported:
      return "HTTP/1.1 208 Already Reported\r\n";
    case HttpStatus::IMUsed:
      return "HTTP/1.1 226 IM Used\r\n";
    case HttpStatus::MultipleChoices:
      return "HTTP/1.1 300 Multiple Choices\r\n";
    case HttpStatus::MovedPermanently:
      return "HTTP/1.1 301 Moved Permanently\r\n";
    case HttpStatus::Found:
      return "HTTP/1.1 302 Found\r\n";
    case HttpStatus::SeeOther:
      return "HTTP/1.1 303 See Other\r\n";
    case HttpStatus::NotModified:
      return "HTTP/1.1 304 Not Modified\r\n";
    case HttpStatus::UseProxy:
      return "HTTP/1.1 305 Use Proxy\r\n";
    case HttpStatus::TemporaryRedirect:
      return "HTTP/1.1 307 Temporary Redirect\r\n";
    case HttpStatus::PermanentRedirect:
      return "HTTP/1.1 308 Permanent Redirect\r\n";
    case HttpStatus::BadRequest:
      return "HTTP/1.1 400 Bad Request\r\n";
    case HttpStatus::Unauthorized:
      return "HTTP/1.1 401 Unauthorized\r\n";
    case HttpStatus::PaymentRequired:
      return "HTTP/1.1 402 Payment Required\r\n";
    case HttpStatus::Forbidden:
      return "HTTP/1.1 403 Forbidden\r\n";
    case HttpStatus::NotFound:
      return "HTTP/1.1 404 Not Found\r\n";
    case HttpStatus::MethodNotAllowed:
      return "HTTP/1.1 405 Method Not Allowed\r\n";
    case HttpStatus::NotAcceptable:
      return "HTTP/1.1 406 Not Acceptable\r\n";
    case HttpStatus::ProxyAuthenticationRequired:
      return "HTTP/1.1 407 Proxy Authentication Required\r\n";
    case HttpStatus::RequestTimeout:
      return "HTTP/1.1 408 Request Timeout\r\n";
    case HttpStatus::Conflict:
      return "HTTP/1.1 409 Conflict\r\n";
    case HttpStatus::Gone:
      return "HTTP/1.1 410 Gone\r\n";
    case HttpStatus::LengthRequired:
      return "HTTP/1.1 411 Length Required\r\n";
    case HttpStatus::PreconditionFailed:
      return "HTTP/1.1 412 Precondition Failed\r\n";
    case HttpStatus::ContentTooLarge:
      return "HTTP/1.1 413 Content Too Large\r\n";
    case HttpStatus::UriTooLong:
      return "HTTP/1.1 414 URI Too Long\r\n";
    case HttpStatus::UnsupportedMediaType:
      return "HTTP/1.1 415 Unsupported Media Type\r\n";
    case HttpStatus::RangeNotSatisfiable:
      return "HTTP/1.1 416 Range Not Satisfiable\r\n";
    case HttpStatus::ExpectationFailed:
      return "HTTP/1.1 417 Expectation Failed\r\n";
    case HttpStatus::ImATeapot:
      return "HTTP/1.1 418 I'm a teapot\r\n";
    case HttpStatus::MisdirectedRequest:
      return "HTTP/1.1 421 Misdirected Request\r\n";
    case HttpStatus::UnprocessableContent:
      return "HTTP/1.1 422 Unprocessable Content\r\n";
    case HttpStatus::Locked:
      return "HTTP/1.1 423 Locked\r\n";
    case HttpStatus::FailedDependency:
      return "HTTP/1.1 424 Failed Dependency\r\n";
    case HttpStatus::TooEarly:
      return "HTTP/1.1 425 Too Early\r\n";
    case HttpStatus::UpgradeRequired:
      return "HTTP/1.1 426 Upgrade Required\r\n";
    case HttpStatus::PreconditionRequired:
      return "HTTP/1.1 428 Precondition Required\r\n";
    case HttpStatus::TooManyRequests:
      return "HTTP/1.1 429 Too Many Requests\r\n";
    case HttpStatus::RequestHeaderFieldsTooLarge:
      return "HTTP/1.1 431 Request Header Fields Too Large\r\n";
    case HttpStatus::UnavailableForLegalReasons:
      return "HTTP/1.1 451 Unavailable For Legal Reasons\r\n";
    case HttpStatus::InternalServerError:
      return "HTTP/1.1 500 Internal Server Error\r\n";
    case HttpStatus::NotImplemented:
      return "HTTP/1.1 501 Not Implemented\r\n";
    case HttpStatus::BadGateway:
      return "HTTP/1.1 502 Bad Gateway\r\n";
    case HttpStatus::ServiceUnavailable:
      return "HTTP/1.1 503 Service Unavailable\r\n";
    case HttpStatus::GatewayTimeout:
      return "HTTP/1.1 504 Gateway Timeout\r\n";
    case HttpStatus::HttpVersionNotSupported:
      return "HTTP/1.1 505 HTTP Version Not Supported\r\n";
    case HttpStatus::VariantAlsoNegotiates:
      return "HTTP/1.1 506 Variant Also Negotiates\r\n";
    case HttpStatus::InsufficientStorage:
      return "HTTP/1.1 507 Insufficient Storage\r\n";
    case HttpStatus::LoopDetected:
      return "HTTP/1.1 508 Loop Detected\r\n";
    case HttpStatus::NotExtended:
      return "HTTP/1.1 510 Not Extended\r\n";
    case HttpStatus::NetworkAuthenticationRequired:
      return "HTTP/1.1 511 Network Authentication Required\r\n";
    default:
      return {};
  }
}

std::string_view ReasonPhrase(uint16_t code) noexcept {
  static constexpr size_t kBefore = std::string_view{"HTTP/1.1 200 "}.size();
  static constexpr size_t kAfter = std::string_view{"\r\n"}.size();
  const auto line = StatusLine(HttpStatus{code});
  return line.empty() ? "Unknown"
                      : line.substr(kBefore, line.size() - kBefore - kAfter);
}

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
      return HttpStatus::InternalServerError;
  }
}

int ErrcodeOf(uint16_t code) noexcept {
  switch (HttpStatus{code}) {
    case HttpStatus::Unauthorized:
      return ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION;
    case HttpStatus::Forbidden:
      return ERRCODE_INSUFFICIENT_PRIVILEGE;
    case HttpStatus::NotFound:
      return ERRCODE_UNDEFINED_FILE;
    case HttpStatus::Conflict:
    case HttpStatus::PreconditionFailed:
      return ERRCODE_T_R_SERIALIZATION_FAILURE;
    case HttpStatus::ContentTooLarge:
      return ERRCODE_PROGRAM_LIMIT_EXCEEDED;
    case HttpStatus::TooManyRequests:
    case HttpStatus::ServiceUnavailable:
      return ERRCODE_INSUFFICIENT_RESOURCES;
    case HttpStatus::RequestTimeout:
    case HttpStatus::BadGateway:
    case HttpStatus::GatewayTimeout:
      return ERRCODE_CONNECTION_FAILURE;
    default:
      return ERRCODE_FDW_ERROR;
  }
}

bool IsRefusal(const irs::pg::SqlErrorData& error) noexcept {
  switch (error.errcode) {
    case ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION:
    case ERRCODE_INSUFFICIENT_PRIVILEGE:
    case ERRCODE_UNDEFINED_FILE:
    case ERRCODE_T_R_SERIALIZATION_FAILURE:
    case ERRCODE_PROGRAM_LIMIT_EXCEEDED:
      return error.remote;
    default:
      return false;
  }
}

}  // namespace sdb::network::http
