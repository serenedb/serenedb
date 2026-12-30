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

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/error/query_location.hpp"
#include "iresearch/utils/optional_idx.hpp"

namespace duckdb {

class ParserException : public Exception {
 public:
  explicit ParserException(std::string_view msg)
    : Exception(ExceptionType::PARSER, msg) {}

  explicit ParserException(
    const irs::containers::FlatHashMap<std::string, std::string>& extra_info,
    std::string_view msg)
    : Exception(extra_info, ExceptionType::PARSER, msg) {}

  template<typename... ARGS>
  explicit ParserException(std::string_view msg, ARGS&&... params)
    : ParserException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {}
  template<typename... ARGS>
  explicit ParserException(QueryLocation error_location, std::string_view msg,
                           ARGS&&... params)
    : ParserException(Exception::InitializeExtraInfo(error_location),
                      ConstructMessage(msg, std::forward<ARGS>(params)...)) {}
  template<typename... ARGS>
  explicit ParserException(const Located auto& at, std::string_view msg,
                           ARGS&&... params)
    : ParserException(Exception::InitializeExtraInfo(at),
                      ConstructMessage(msg, std::forward<ARGS>(params)...)) {}

  static ParserException SyntaxError(std::string_view query,
                                     std::string_view error_message,
                                     QueryLocation error_location);
};

}  // namespace duckdb
