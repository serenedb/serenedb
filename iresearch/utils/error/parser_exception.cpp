#include "iresearch/utils/error/parser_exception.hpp"
#include "iresearch/utils/error/query_location.hpp"
#include <string>

namespace duckdb {

ParserException::ParserException(std::string_view msg) : Exception(ExceptionType::PARSER, msg) {
}

ParserException::ParserException(const irs::containers::NodeHashMap<std::string, std::string> &extra_info, std::string_view msg)
    : Exception(extra_info, ExceptionType::PARSER, msg) {
}

ParserException ParserException::SyntaxError(std::string_view query, std::string_view error_message,
                                             QueryLocation error_location) {
	return ParserException(Exception::InitializeExtraInfo("SYNTAX_ERROR", error_location), error_message);
}

} // namespace duckdb
