////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/common/exception/parser_exception.hpp"

#include <string>

#include "iresearch/common/query_location.hpp"
#include "iresearch/parser/query_error_context.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {

ParserException::ParserException(std::string_view msg)
  : Exception(ExceptionType::PARSER, msg) {}

ParserException::ParserException(
  const irs::containers::FlatHashMap<std::string, std::string>& extra_info,
  std::string_view msg)
  : Exception(extra_info, ExceptionType::PARSER, msg) {}

ParserException ParserException::SyntaxError(std::string_view query,
                                             std::string_view error_message,
                                             QueryLocation error_location) {
  return ParserException(
    Exception::InitializeExtraInfo("SYNTAX_ERROR", error_location),
    error_message);
}

}  // namespace duckdb
