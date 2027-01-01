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

#include "server/optimizer/type.hpp"

#include <absl/strings/ascii.h>

#include <magic_enum/magic_enum.hpp>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {

std::vector<std::string> ListAllOptimizers() {
  std::vector<std::string> names;
  names.reserve(magic_enum::enum_count<OptimizerType>() - 1);
  for (const auto type : magic_enum::enum_values<OptimizerType>()) {
    if (type != OptimizerType::INVALID) {
      names.push_back(absl::AsciiStrToLower(magic_enum::enum_name(type)));
    }
  }
  return names;
}

OptimizerType OptimizerTypeFromString(std::string_view str) {
  const auto type =
    magic_enum::enum_cast<OptimizerType>(str, magic_enum::case_insensitive);
  if (!type || type == OptimizerType::INVALID) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Optimizer type \"", str, "\" not recognized\n",
                            StringUtil::CandidatesErrorMessage(
                              ListAllOptimizers(), absl::AsciiStrToLower(str),
                              "Candidate optimizers")));
  }
  return *type;
}

}  // namespace duckdb
