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
#include <iresearch/common/types/value.hpp>
#include <magic_enum/magic_enum.hpp>
#include <span>
#include <string_view>

namespace duckdb {

class ClientContext;

}  // namespace duckdb
namespace irs {

duckdb::Value GetSetting(duckdb::ClientContext& context, std::string_view name);

uint32_t GetIntSetting(duckdb::ClientContext& context, std::string_view name);

int64_t GetSignedIntSetting(duckdb::ClientContext& context,
                            std::string_view name);

double GetDoubleSetting(duckdb::ClientContext& context, std::string_view name);

bool GetBoolSetting(duckdb::ClientContext& context, std::string_view name);

uint32_t GetEnumSetting(duckdb::ClientContext& context, std::string_view name,
                        std::span<const std::string_view> options);

template<typename E>
E GetEnumSetting(duckdb::ClientContext& context, std::string_view name) {
  return magic_enum::enum_value<E>(
    GetEnumSetting(context, name, magic_enum::enum_names<E>()));
}

}  // namespace irs
