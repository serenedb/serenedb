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

#include <tuple>

#include "iresearch/iceberg/function/iceberg_functions.hpp"
#include "iresearch/iceberg/function/iceberg_listing.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

constexpr std::tuple kColumns{
  Col{
    "manifest_path",
    [](const auto& row) -> const auto& { return row.manifest->manifest_path; }},
  Col{"manifest_sequence_number",
      [](const auto& row) { return row.manifest->sequence_number; }},
  Col{"manifest_content",
      [](const auto& row) {
        return IcebergManifestContentTypeToString(row.manifest->content);
      }},
  Col{"status",
      [](const auto& row) {
        return IcebergManifestEntryStatusTypeToString(row.entry->status);
      }},
  Col{"content",
      [](const auto& row) {
        return IcebergManifestEntryContentTypeToString(
          row.entry->data_file.content);
      }},
  Col{"file_path",
      [](const auto& row) -> const auto& {
        return row.entry->data_file.file_path;
      }},
  Col{"file_format",
      [](const auto& row) -> const auto& {
        return row.entry->data_file.file_format;
      }},
  Col{"record_count",
      [](const auto& row) { return row.entry->data_file.record_count; }},
  Col{"data_sequence_number",
      [](const auto& row) {
        return row.entry->GetSequenceNumber(*row.manifest);
      }},
  Col{"file_sequence_number",
      [](const auto& row) {
        return row.entry->GetFileSequenceNumber(*row.manifest);
      }},
};

ListedFiles List(ClientContext&, TableFunctionInitInput& input) {
  return ListedFiles{downCast<ListedScan>(*input.bind_data)};
}

}  // namespace

void AddIcebergMetadata(BuiltinFunctions& loader) {
  loader.AddFunction(ListingFunction<kColumns, List, BindListedFiles>(
    "iceberg_metadata", ListedTableSignature(true)));
}

}  // namespace duckdb
