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

#include "iresearch/utils/error/binder_exception.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {

BinderException::BinderException(const std::string& msg)
  : Exception(ExceptionType::BINDER, msg) {}

BinderException::BinderException(
  const irs::containers::FlatHashMap<std::string, std::string>& extra_info,
  const std::string& msg)
  : Exception(extra_info, ExceptionType::BINDER, msg) {}

BinderException BinderException::ColumnNotFound(
  const Identifier& name, std::span<const Identifier> similar_bindings,
  QueryLocation location) {
  auto extra_info =
    Exception::InitializeExtraInfo("COLUMN_NOT_FOUND", location);
  extra_info["name"] = name.GetIdentifierName();
  extra_info["sqlstate"] = "42703";
  if (!similar_bindings.empty()) {
    extra_info["candidates"] =
      absl::StrJoin(similar_bindings, ",", IdentifierNameFormatter());
    return BinderException(
      extra_info, absl::StrCat("Referenced column \"", name.GetIdentifierName(),
                               "\" not found in FROM clause!",
                               StringUtil::CandidatesMessage(
                                 IdentifiersToStrings(similar_bindings),
                                 "Candidate bindings")));
  }
  return BinderException(
    extra_info,
    absl::StrCat("Referenced column \"", name.GetIdentifierName(),
                 "\" was not found because the FROM clause is missing"));
}

BinderException BinderException::MissingName(std::string_view sqlstate,
                                             const std::string& message) {
  return BinderException{{{"sqlstate", std::string{sqlstate}}}, message};
}

BinderException BinderException::Unsupported(QueryLocation location,
                                             const std::string& message) {
  return BinderException{
    Exception::InitializeExtraInfo("UNSUPPORTED", location), message};
}

}  // namespace duckdb
