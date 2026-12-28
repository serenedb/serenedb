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

#include "iresearch/utils/error/parser_exception.hpp"

#include <string>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/query_location.hpp"
#include "server/parser/query_error_context.hpp"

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
