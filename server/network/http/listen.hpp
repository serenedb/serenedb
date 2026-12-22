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

#include "server/network/http/api.hpp"
#include "server/network/listen_spec.hpp"

namespace sdb::network {

struct HttpListenOptions final : ListenOptions {
  bool https = false;
  std::vector<const http::Api*> apis;
  std::string database;
  std::string schema;
  std::string anonymous_role;
  bool create_schema = true;
};

const HttpListenOptions& HttpOptions(const ListenSpec& spec);

}  // namespace sdb::network
