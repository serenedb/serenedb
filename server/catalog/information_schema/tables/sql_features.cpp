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

#include <string_view>

#include "server/catalog/system/array_table.hpp"

namespace sdb::pg {
namespace {

struct SqlFeature {
  std::string_view id;
  std::string_view name;
  std::string_view sub_id;
  std::string_view sub_name;
  std::string_view is_supported;
  std::string_view comments;
};

constexpr SqlFeature kFeatures[] = {
#include "server/catalog/system/generated/sql_features.gen.inc"
};

constexpr auto kFeature = Shape<kInfoSqlFeaturesSql, const SqlFeature>(
  Col<"feature_id">(&SqlFeature::id), Col<"feature_name">(&SqlFeature::name),
  Col<"sub_feature_id">(&SqlFeature::sub_id),
  Col<"sub_feature_name">(&SqlFeature::sub_name),
  Col<"is_supported">(&SqlFeature::is_supported),
  Col<"comments">(&SqlFeature::comments));

}  // namespace

constinit const SystemTable gInfoSqlFeatures =
  SystemTableOf<StaticTable<kFeature, kFeatures>>();

}  // namespace sdb::pg
