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

#include "iresearch/iceberg/function/iceberg_listing.hpp"

#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/string_vector.hpp"
#include "iresearch/iceberg/catalog/iceberg_names.hpp"
#include "iresearch/iceberg/iceberg_options.hpp"

namespace duckdb {
namespace {

std::unique_ptr<ListedScan> ScanOf(ClientContext& context,
                                   TableFunctionBindInput& input) {
  auto data = std::make_unique<ListedScan>();
  data->scan =
    sdb::remote::NamedScan(context, input, sdb::remote::NameIn(input),
                           IcebergOptions{input.named_parameters});
  return data;
}

}  // namespace

const ListedFile* ListedFiles::Next(ClientContext&) {
  for (; _manifest != _manifests.size(); ++_manifest, _entry = 0) {
    const auto& manifest = _manifests[_manifest];
    const auto& entries = manifest.GetManifestEntries();
    if (_entry != entries.size()) {
      _row = {.manifest = &manifest.file, .entry = &entries[_entry++]};
      return &_row;
    }
  }
  return nullptr;
}

FunctionSignature ListedTableSignature(bool snapshots) {
  return FunctionSignature{}
    .AddPositionalOnly("path", LogicalType::VARCHAR)
    .WithTypedKwargs("options", [&](TypedKwargs& options) {
      IcebergOptions::AddTo(options, snapshots);
    });
}

std::unique_ptr<FunctionData> BindListedTable(ClientContext& context,
                                              TableFunctionBindInput& input) {
  return ScanOf(context, input);
}

std::unique_ptr<FunctionData> BindListedFiles(ClientContext& context,
                                              TableFunctionBindInput& input) {
  auto data = ScanOf(context, input);
  const auto& scan = *data->scan;
  if (scan.snapshot_info.snapshot) {
    data->manifests =
      IcebergManifestList::Load(scan.location, scan.metadata,
                                scan.snapshot_info, context, scan.options);
  }
  return data;
}

Vector JsonToVariant(ClientContext& context, std::string_view json) {
  Vector text{LogicalType::JSON(), 1};
  FlatVector::GetDataMutable<string_t>(text)[0] =
    StringVector::AddString(text, json);
  Vector variant{LogicalType::VARIANT(), 1};
  VectorOperations::Cast(context, text, variant, 1);
  return variant;
}

}  // namespace duckdb
