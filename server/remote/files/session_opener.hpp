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

#include <memory>

#include "iresearch/io/files/opener.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/files.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/file_opener.hpp"

namespace irs::httpfs {

class SessionOpener final {
 public:
  explicit SessionOpener(duckdb::optional_ptr<duckdb::FileOpener> opener) {
    if (auto* session =
          duckdb::FileOpener::TryGetClientContext(opener).get_mutable()) {
      _session = sdb::ConnectionContext::Get(*session).weak_from_this();
      _has_session = true;
    }
  }

  template<typename Use>
  bool With(Use&& use) const {
    if (!_has_session) {
      duckdb::RuntimeFileOpener opener;
      return use(opener);
    }
    const auto session = _session.lock();
    if (!session) {
      return false;
    }
    sdb::ConnectionFileOpener opener{*session};
    return use(opener);
  }

 private:
  std::weak_ptr<sdb::ConnectionContext> _session;
  bool _has_session = false;
};

}  // namespace irs::httpfs
