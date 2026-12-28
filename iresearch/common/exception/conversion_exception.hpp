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

#pragma once

#include "iresearch/common/exception.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/query_location.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace duckdb {

class ConversionException : public Exception {
 public:
  explicit ConversionException(const std::string& msg);

  explicit ConversionException(QueryLocation error_location,
                               const std::string& msg);

  explicit ConversionException(
    const irs::containers::FlatHashMap<std::string, std::string>& extra_info,
    const std::string& msg);

  template<typename... ARGS>
  explicit ConversionException(const std::string& msg, ARGS&&... params)
    : ConversionException(
        ConstructMessage(msg, std::forward<ARGS>(params)...)) {}

  template<typename... ARGS>
  explicit ConversionException(QueryLocation error_location,
                               const std::string& msg, ARGS&&... params)
    : ConversionException(
        error_location, ConstructMessage(msg, std::forward<ARGS>(params)...)) {}
};

}  // namespace duckdb
