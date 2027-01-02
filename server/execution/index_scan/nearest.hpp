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
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "iresearch/index/field_meta.hpp"
#include "iresearch/search/docs/root.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/types/geometry_type.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/geo/cells.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/utils/sync/blocking_once.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/planner/expression/expression.hpp"

namespace sdb::connector {

struct ScanGlobalState;
struct ScanLocalState;

struct NearestSpec {
  irs::field_id field = irs::field_limits::invalid();
  irs::DictRef dict;
  irs::field_id stored = irs::field_limits::invalid();
  duckdb::LogicalType stored_type;
  irs::geo::CellSearch::ptr cells;
  double unit = 1;
  double cost = 0;
  duckdb::GeometryAxes axes;
  std::unique_ptr<const duckdb::Expression> distance;
  uint64_t rows = 0;
  bool keeps_ties = false;
};

struct FoundNearest {
  std::vector<irs::doc_id_t> docs;
  std::vector<double> distances;
};

struct NearestDocs {
  irs::BlockingOnce search;
  std::optional<FoundNearest> found;
};

void BeginNearest(ScanGlobalState& g);

void WriteDistances(const ScanGlobalState& g, uint32_t seg,
                    std::span<const irs::doc_id_t> docs,
                    duckdb::DataChunk& output);

irs::docs::Root::ptr MakeNearestRoot(ScanGlobalState& g, ScanLocalState& l,
                                     uint32_t seg,
                                     const irs::QueryBuilder& where);

}  // namespace sdb::connector
