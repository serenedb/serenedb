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

#include "iresearch/utils/geo/shape_text_reader.hpp"
#include "server/function/set.hpp"
#include "server/function/spatial/binding.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

std::unique_ptr<Expression> ReadShapeOf(std::unique_ptr<Expression> text,
                                        irs::geo::ShapeTextOptions options);

std::unique_ptr<Expression> ShapeOfBytes(std::unique_ptr<Expression> bytes);

const Expression* TextOfShape(const Expression& shape);

void AddOverJson(ScalarFunctionSet& set, const LogicalType& result,
                 std::span<const GeoParameter> more = {});

}  // namespace duckdb
