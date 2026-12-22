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
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "server/network/pg/auth/auth_file.hpp"
#include "server/network/pg/auth/hba.hpp"

namespace sdb::network::pg::hba {

struct IdentLine {
  uint32_t line_number = 0;
  uint32_t file = 0;
  std::string map;
  AuthToken system_user;
  AuthToken role;
};

struct IdentMap {
  std::vector<IdentLine> lines;
  std::vector<std::string> files;
};

IdentMap ParseIdent(std::string_view text, std::string_view file,
                    std::string& error);

std::shared_ptr<const IdentMap> GetIdentMap();

std::string SetIdentFromTextString(std::string_view text);

std::string LoadIdentFile(std::string& text);

void SetIdentConfig(std::string path);

bool CheckUserMap(std::string_view map, std::string_view role,
                  std::string_view system_user, MembershipFn is_member);

std::string MapRole(std::string_view map, std::string_view system_user);

}  // namespace sdb::network::pg::hba
