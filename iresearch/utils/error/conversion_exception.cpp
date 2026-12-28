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

#include "iresearch/utils/error/conversion_exception.hpp"

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/query_location.hpp"

namespace duckdb {

ConversionException::ConversionException(const std::string& msg)
  : Exception(ExceptionType::CONVERSION, msg) {}

ConversionException::ConversionException(QueryLocation error_location,
                                         const std::string& msg)
  : Exception(Exception::InitializeExtraInfo(error_location),
              ExceptionType::CONVERSION, msg) {}

ConversionException::ConversionException(
  const irs::containers::FlatHashMap<std::string, std::string>& extra_info,
  const std::string& msg)
  : Exception(extra_info, ExceptionType::CONVERSION, msg) {}

}  // namespace duckdb
