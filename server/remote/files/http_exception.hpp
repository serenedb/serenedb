////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>

#include <string>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "server/network/http/client.hpp"

namespace duckdb {

class HTTPException : public Exception {
 public:
  template<typename>
  struct ResponseShape {
    typedef int status;  // NOLINT
  };

  explicit HTTPException(const std::string& message)
    : Exception(ExceptionType::HTTP, message) {}

  template<typename RESPONSE,
           typename ResponseShape<decltype(RESPONSE::status)>::status = 0,
           typename... ARGS>
  explicit HTTPException(RESPONSE& response, const std::string& msg,
                         ARGS&&... params)
    : HTTPException(static_cast<int>(response.status), response.body,
                    response.headers, response.reason, msg,
                    std::forward<ARGS>(params)...) {}

  template<typename>
  struct ResponseWrapperShape {
    typedef int code;  // NOLINT
  };

  template<typename RESPONSE,
           typename ResponseWrapperShape<decltype(RESPONSE::code)>::code = 0,
           typename... ARGS>
  explicit HTTPException(RESPONSE& response, const std::string& msg,
                         ARGS&&... params)
    : HTTPException(static_cast<int>(response.code), response.body,
                    response.headers, response.error, msg,
                    std::forward<ARGS>(params)...) {}

  template<typename HEADERS, typename... ARGS>
  explicit HTTPException(int status_code, const std::string& response_body,
                         const HEADERS& headers, const std::string& reason,
                         const std::string& msg, ARGS&&... params)
    : Exception(HTTPExtraInfo(status_code, response_body, headers, reason),
                ExceptionType::HTTP,
                ConstructMessage(msg, std::forward<ARGS>(params)...)) {}

  template<typename HEADERS>
  static irs::containers::FlatHashMap<std::string, std::string> HTTPExtraInfo(
    int status_code, const std::string& response_body, const HEADERS& headers,
    const std::string& reason) {
    irs::containers::FlatHashMap<std::string, std::string> extra_info;
    extra_info["status_code"] = absl::StrCat(status_code);
    extra_info["reason"] = reason;
    extra_info["response_body"] = response_body;
    for (auto& entry : headers) {
      extra_info[absl::StrCat("header_", entry.first)] = entry.second;
    }
    return extra_info;
  }

  static uint16_t StatusOf(const ErrorData& error) {
    const auto& info = error.ExtraInfo();
    const auto status = info.find("status_code");
    uint32_t code = 0;
    return status != info.end() && absl::SimpleAtoi(status->second, &code)
             ? code
             : 0;
  }

  static bool IsRefusal(const ErrorData& error) {
    const auto status = StatusOf(error);
    return status != 0 && !irs::http::IsRetryable(status);
  }
};

}  // namespace duckdb
