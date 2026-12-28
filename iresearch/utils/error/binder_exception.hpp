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
#include <utility>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/error/query_location.hpp"
#include "server/parser/query_error_context.hpp"

namespace duckdb {

class BinderException : public Exception {
 public:
  explicit BinderException(const std::string& msg);

  explicit BinderException(
    const irs::containers::FlatHashMap<std::string, std::string>& extra_info,
    const std::string& msg);

  template<typename... ARGS>
  explicit BinderException(const std::string& msg, ARGS&&... params)
    : BinderException(ConstructMessage(msg, std::forward<ARGS>(params)...)) {}

  template<typename... ARGS>
  explicit BinderException(const TableRef& ref, const std::string& msg,
                           ARGS&&... params)
    : BinderException(Exception::InitializeExtraInfo(ref),
                      ConstructMessage(msg, std::forward<ARGS>(params)...)) {}
  template<typename... ARGS>
  explicit BinderException(const ParsedExpression& expr, const std::string& msg,
                           ARGS&&... params)
    : BinderException(Exception::InitializeExtraInfo(expr),
                      ConstructMessage(msg, std::forward<ARGS>(params)...)) {}

  template<typename... ARGS>
  explicit BinderException(const Expression& expr, const std::string& msg,
                           ARGS&&... params)
    : BinderException(Exception::InitializeExtraInfo(expr),
                      ConstructMessage(msg, std::forward<ARGS>(params)...)) {}

  template<typename... ARGS>
  explicit BinderException(QueryErrorContext error_context,
                           const std::string& msg, ARGS&&... params)
    : BinderException(Exception::InitializeExtraInfo(error_context),
                      ConstructMessage(msg, std::forward<ARGS>(params)...)) {}

  template<typename... ARGS>
  explicit BinderException(QueryLocation error_location, const std::string& msg,
                           ARGS&&... params)
    : BinderException(Exception::InitializeExtraInfo(error_location),
                      ConstructMessage(msg, std::forward<ARGS>(params)...)) {}

  static BinderException ColumnNotFound(
    const Identifier& name, std::span<const Identifier> similar_bindings,
    QueryErrorContext context = QueryErrorContext());
  static BinderException NoMatchingFunction(
    const Identifier& name, std::span<const LogicalType> arguments,
    std::span<const std::pair<Identifier, LogicalType>> named_arguments,
    std::span<const std::string> candidates, std::string_view hint);
  static BinderException Unsupported(ParsedExpression& expr,
                                     const std::string& message);
};

}  // namespace duckdb
