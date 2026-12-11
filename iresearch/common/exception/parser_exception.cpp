#include "iresearch/common/exception/parser_exception.hpp"
#include "iresearch/common/query_location.hpp"
#include "iresearch/common/to_string.hpp"
#include "iresearch/parser/query_error_context.hpp"

namespace duckdb {

ParserException::ParserException(std::string_view msg) : Exception(ExceptionType::PARSER, msg) {
}

ParserException::ParserException(const unordered_map<string, string> &extra_info, std::string_view msg)
    : Exception(extra_info, ExceptionType::PARSER, msg) {
}

ParserException ParserException::SyntaxError(std::string_view query, std::string_view error_message,
                                             QueryLocation error_location) {
	return ParserException(Exception::InitializeExtraInfo("SYNTAX_ERROR", error_location), error_message);
}

} // namespace duckdb
