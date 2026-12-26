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

#include "iresearch/common/enums/result_eagerness.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/planner/expression/bound_parameter_data.hpp"

namespace duckdb {

class ResultFormat;

struct QueryParameters {
  optional_ptr<const identifier_map_t<BoundParameterData>> statement_args;
  std::shared_ptr<ResultFormat> format;
  ResultEagerness result_eagerness = ResultEagerness::AUTO;
  bool caller_drives = false;
  bool failure_keeps_block = false;
};

}  // namespace duckdb
