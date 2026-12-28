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

#include <optional>
#include <vector>

#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/types/string_heap.hpp"

namespace irs::geo {

class ShapeJoiner {
 public:
  ShapeJoiner() : _writer{_heap} {}

  void Clear();

  void Add(const GeometryRow& row);

  void Add(const duckdb::string_t& blob);

  void Add(const ShapeJoiner& other);

  std::optional<duckdb::string_t> Finish(ShapeWriter& writer) const;

 private:
  void Start(duckdb::GeometryShape shape);

  duckdb::StringHeap _heap;
  ShapeWriter _writer;
  std::vector<duckdb::string_t> _parts;
  duckdb::GeometryShape _shape;
  bool _same_type = true;
};

}  // namespace irs::geo
