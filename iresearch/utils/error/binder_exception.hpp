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

#include <span>
#include <string>
#include <utility>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/error/query_location.hpp"

namespace duckdb {

class BinderException : public Exception {
 public:
  explicit BinderException(const std::string& msg)
    : Exception(ExceptionType::BINDER, msg) {}

  explicit BinderException(
    const irs::containers::FlatHashMap<std::string, std::string>& extra_info,
    const std::string& msg)
    : Exception(extra_info, ExceptionType::BINDER, msg) {}

  template<typename... ARGS>
  explicit BinderException(const std::string& msg, ARGS&&... params)
    : BinderException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {}

  template<typename... ARGS>
  explicit BinderException(const Located auto& at, const std::string& msg,
                           ARGS&&... params)
    : BinderException(Exception::InitializeExtraInfo(at),
                      ConstructMessage(msg, std::forward<ARGS>(params)...)) {}

  template<typename... ARGS>
  explicit BinderException(QueryLocation error_location, const std::string& msg,
                           ARGS&&... params)
    : BinderException(Exception::InitializeExtraInfo(error_location),
                      ConstructMessage(msg, std::forward<ARGS>(params)...)) {}

  static BinderException ColumnNotFound(
    const Identifier& name, std::span<const Identifier> similar_bindings,
    QueryLocation location = {});
  static BinderException MissingName(std::string_view sqlstate,
                                     const std::string& message);
  static BinderException Unsupported(QueryLocation location,
                                     const std::string& message);
  static BinderException Unsupported(const Located auto& at,
                                     const std::string& message) {
    return Unsupported(at.GetQueryLocation(), message);
  }
};

}  // namespace duckdb
