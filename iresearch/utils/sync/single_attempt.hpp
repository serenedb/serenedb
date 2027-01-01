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

#include <exception>

#include "iresearch/utils/sync/blocking_once.hpp"

namespace irs {

class SingleAttempt {
 public:
  template<typename F>
  void Call(F&& f) {
    _once.Call([&] {
      try {
        f();
      } catch (...) {
        _error = std::current_exception();
      }
    });
    if (_error) {
      std::rethrow_exception(_error);
    }
  }

 private:
  BlockingOnce _once;
  std::exception_ptr _error;
};

}  // namespace irs
