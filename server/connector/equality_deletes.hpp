////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <iresearch/parser/parsed_expression.hpp>
#include <memory>
#include <optional>
#include <span>
#include <string_view>

#include "catalog/definition.hpp"
#include "connector/file_manifest.hpp"
#include "connector/view_fast_path.hpp"

namespace sdb::connector {

inline constexpr std::string_view kFileIndexColumn = "file_index";
inline constexpr std::string_view kRowNumberColumn = "row_number";

std::optional<std::unique_ptr<duckdb::ParsedExpression>> RowsDeletedByValue(
  const IcebergObserve& observe, const ViewFastPath& source,
  std::span<const catalog::ViewColumn> columns);

}  // namespace sdb::connector
