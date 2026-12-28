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

#include <cstdint>
#include <iresearch/planner/binder.hpp>
#include <iresearch/planner/bound_statement.hpp>
#include <iresearch/planner/operator/logical_get.hpp>
#include <memory>
#include <optional>
#include <span>

#include "catalog/object.hpp"
#include "connector/file_manifest.hpp"

namespace sdb::connector {

struct ChangedFiles {
  std::span<const search::FileManifestEntry> files;
  uint64_t first_id = 0;
  int64_t version = 0;
};

struct IndexRows {
  duckdb::BoundStatement fill;
  std::shared_ptr<const search::FileManifest> manifest;
};

duckdb::BoundStatement BindRowsOf(duckdb::Binder& binder,
                                  const catalog::Object& view);
duckdb::LogicalGet& ScanOf(duckdb::LogicalOperator& plan);

struct SourceUse {
  bool alone = true;
  bool row_by_row = true;
};

SourceUse UseOfSource(const duckdb::LogicalOperator& plan) noexcept;

std::optional<IndexRows> BindIndexRows(duckdb::Binder& binder,
                                       const catalog::Object& view,
                                       const catalog::Object& index,
                                       const ChangedFiles* changed = nullptr);

}  // namespace sdb::connector
