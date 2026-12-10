#include "iresearch/common/exception/conversion_exception.hpp"
#include "iresearch/common/query_location.hpp"
#include "iresearch/common/types.hpp"

namespace duckdb {

ConversionException::ConversionException(const string &msg) : Exception(ExceptionType::CONVERSION, msg) {
}

ConversionException::ConversionException(QueryLocation error_location, const string &msg)
    : Exception(Exception::InitializeExtraInfo(error_location), ExceptionType::CONVERSION, msg) {
}

ConversionException::ConversionException(const unordered_map<string, string> &extra_info, const string &msg)
    : Exception(extra_info, ExceptionType::CONVERSION, msg) {
}

} // namespace duckdb
