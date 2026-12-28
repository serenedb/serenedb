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

#include "iresearch/function/function_list.hpp"

#include "iresearch/core_functions/aggregate/algebraic_functions.hpp"
#include "iresearch/core_functions/aggregate/distributive_functions.hpp"
#include "iresearch/core_functions/aggregate/holistic_functions.hpp"
#include "iresearch/core_functions/aggregate/nested_functions.hpp"
#include "iresearch/core_functions/aggregate/regression_functions.hpp"
#include "iresearch/core_functions/aggregate/variant_functions.hpp"
#include "iresearch/core_functions/scalar/array_functions.hpp"
#include "iresearch/core_functions/scalar/bit_functions.hpp"
#include "iresearch/core_functions/scalar/blob_functions.hpp"
#include "iresearch/core_functions/scalar/date_functions.hpp"
#include "iresearch/core_functions/scalar/debug_functions.hpp"
#include "iresearch/core_functions/scalar/enum_functions.hpp"
#include "iresearch/core_functions/scalar/generic_functions.hpp"
#include "iresearch/core_functions/scalar/list_functions.hpp"
#include "iresearch/core_functions/scalar/map_functions.hpp"
#include "iresearch/core_functions/scalar/math_functions.hpp"
#include "iresearch/core_functions/scalar/operators_functions.hpp"
#include "iresearch/core_functions/scalar/random_functions.hpp"
#include "iresearch/core_functions/scalar/string_functions.hpp"
#include "iresearch/core_functions/scalar/struct_functions.hpp"
#include "iresearch/core_functions/scalar/union_functions.hpp"
#include "iresearch/main/builtins.hpp"

namespace duckdb {
namespace {

constexpr StaticFunction kCoreFunctions[] = {
#include "iresearch/core_functions/function_list.gen.inc"
};

}  // namespace

void RegisterCoreFunctions(BuiltinFunctions& builtins) {
  RegisterFunctions(builtins, kCoreFunctions);
}

}  // namespace duckdb
