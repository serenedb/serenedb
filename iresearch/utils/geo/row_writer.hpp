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

#include <span>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs::geo {

class RowWriter : public ShapeWriter {
 public:
  RowWriter(std::span<const duckdb::Vector> rows, duckdb::Vector& result)
    : ShapeWriter{duckdb::StringVector::GetStringHeap(result)},
      _rows{rows},
      _result{result} {}

  duckdb::string_t Same(const GeometryRow& row);

 private:
  std::span<const duckdb::Vector> _rows;
  duckdb::Vector& _result;
  bool _shares_heaps = false;
};

}  // namespace irs::geo
