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

#include <string>
#include <vector>

#include "catalog/definition.h"
#include "iresearch/parser/parsed_data/create_info.hpp"

namespace duckdb {

struct CreateSubscriptionInfo final
  : CreateInfoOf<CreateSubscriptionInfo, sdb::catalog::Kind::Subscription> {
  std::string ToString() const final;

  std::string connection;
  std::vector<std::string> publications;
  sdb::catalog::Options options;
};

std::string SubscriptionOptionsToString(const sdb::catalog::Options& options);

}  // namespace duckdb
