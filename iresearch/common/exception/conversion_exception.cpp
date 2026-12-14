#include "iresearch/common/exception/conversion_exception.hpp"
#include "iresearch/common/query_location.hpp"
#include "iresearch/common/types.hpp"

namespace duckdb {

ConversionException::ConversionException(const std::string &msg) : Exception(ExceptionType::CONVERSION, msg) {
}

ConversionException::ConversionException(QueryLocation error_location, const std::string &msg)
    : Exception(Exception::InitializeExtraInfo(error_location), ExceptionType::CONVERSION, msg) {
}

ConversionException::ConversionException(const irs::containers::NodeHashMap<std::string, std::string> &extra_info, const std::string &msg)
    : Exception(extra_info, ExceptionType::CONVERSION, msg) {
}

} // namespace duckdb
