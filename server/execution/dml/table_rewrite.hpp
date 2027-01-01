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

#include <memory>
#include <span>

#include "iresearch/runtime/client_context.hpp"
#include "server/catalog/column_id.hpp"
#include "server/catalog/object.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/session/progress/registry.hpp"
#include "server/storage/layout.hpp"

namespace sdb::connector {

struct NewColumn {
  ColumnId storage = 0;
  std::unique_ptr<duckdb::Expression> value;
};

void RewriteTable(duckdb::ClientContext& context, const catalog::Object& table,
                  const search::LayoutChange& change,
                  std::span<const NewColumn> added = {},
                  pg::ProgressMetrics* progress = nullptr);

}  // namespace sdb::connector
