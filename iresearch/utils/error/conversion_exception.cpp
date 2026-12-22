#include "iresearch/utils/error/conversion_exception.hpp"
#include "iresearch/utils/error/query_location.hpp"
#include "iresearch/types/logical_type.hpp"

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
