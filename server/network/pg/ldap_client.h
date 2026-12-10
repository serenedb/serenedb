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

#include <chrono>
#include <iresearch/network/asio_ns.hpp>
#include <string>
#include <string_view>
#include <yaclib/coro/task.hpp>

#include "network/pg/hba.h"

namespace sdb::network::pg {

yaclib::Task<std::string> LdapLogin(asio_ns::io_context& io,
                                    const hba::LdapOptions& options,
                                    std::string_view user,
                                    std::string_view password,
                                    std::chrono::milliseconds timeout);

}  // namespace sdb::network::pg
