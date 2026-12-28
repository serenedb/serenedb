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

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <string>
#include <string_view>

#include "iresearch/types/logical_type.hpp"
#include "server/catalog/lookup.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/function/function.hpp"

namespace sdb::catalog {

std::string Describe(const Lookup& names, const Object& object, Oid part = 0);
std::string DescribeDependent(const Lookup& names, const Object& dependent);
std::string DescribeDefinition(const Lookup& names, const Object& dependent,
                               Oid part = 0);
std::string OtherObjects(size_t count);

std::string TypeName(const Lookup& names, const duckdb::LogicalType& type);
std::string SignatureOf(const Lookup& names, const Object& function);
const duckdb::FunctionSignature* OnlySignature(const Object& builtin);

template<typename Names>
std::string CaseHint(Names&& names, std::string_view written) {
  for (const std::string_view name : names) {
    if (absl::EqualsIgnoreCase(name, written)) {
      return absl::StrCat("Did you mean \"", name, "\"?");
    }
  }
  return {};
}

}  // namespace sdb::catalog
