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
#include <utility>

namespace irs {

template<typename Objects, typename T, typename Delete>
T* PushOwned(Objects& objects, std::unique_ptr<T, Delete> object) {
  objects.push_back(object.get());
  return object.release();
}

template<typename Objects>
void DestroyEach(Objects&& objects) noexcept {
  for (auto*& object : objects) {
    if (object) {
      std::destroy_at(std::exchange(object, nullptr));
    }
  }
}

template<typename Objects>
void DeleteEach(Objects&& objects) noexcept {
  for (auto*& object : objects) {
    delete std::exchange(object, nullptr);
  }
}

}  // namespace irs
