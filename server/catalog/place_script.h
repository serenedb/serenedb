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

#include <absl/functional/function_ref.h>

#include <string>
#include <string_view>
#include <vector>

#include "catalog/object.h"
#include "catalog/oid.h"
#include "catalog/print.h"

namespace sdb::catalog {

inline constexpr std::string_view kScriptHead =
  "SET search_path TO '';\n"
  "SET check_function_bodies = false;\n"
  "SET integer_division = false;\n";

struct PlaceScript {
  std::string before_rows;
  std::vector<const Object*> tables;
  std::string after_rows;
};

PlaceScript ScriptOf(const Printer& printer, Oid place,
                     absl::FunctionRef<bool(const Object&)> wanted);

}  // namespace sdb::catalog
