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
#include <utility>
#include <vector>

#include "iresearch/types/name/identifier.hpp"
#include "server/parser/info/create.hpp"

namespace duckdb {

struct ServerOption {
  std::string ToString() const;

  std::string name;
  std::string value;
};

struct CreateServerInfo final
  : CreateInfoOf<CreateServerInfo, sdb::catalog::Kind::Server> {
  std::string ToString() const final;

  Identifier wrapper;
  std::string type;
  std::string version;
  std::vector<ServerOption> options;
};

}  // namespace duckdb
