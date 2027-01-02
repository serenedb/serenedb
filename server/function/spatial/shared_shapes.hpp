////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2027 SereneDB GmbH, Berlin, Germany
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

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>

#include <memory>
#include <string>
#include <tuple>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/globe_shape.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/relate.hpp"

namespace duckdb {

class SharedShapes {
 public:
  template<typename Shape>
  std::shared_ptr<const Shape> Get(const string_t& blob) {
    constexpr size_t kLeastBytes = 1024;
    if (blob.GetSize() < kLeastBytes) {
      return nullptr;
    }
    const absl::MutexLock lock{_mutex};
    auto& known = std::get<Known<Shape>>(_known);
    if (!known.shape || known.blob != blob.AsView()) {
      auto shape = std::make_shared<Shape>();
      shape->Read(irs::geo::GeometryRow{blob});
      shape->PrepareToShare();
      known.shape = std::move(shape);
      known.blob = blob.AsView();
    }
    return known.shape;
  }

 private:
  template<typename Shape>
  struct Known {
    std::string blob;
    std::shared_ptr<const Shape> shape;
  };

  absl::Mutex _mutex;
  std::tuple<Known<irs::geo::PlaneShape>, Known<irs::geo::RelateShape>,
             Known<irs::geo::GlobeShape>>
    _known ABSL_GUARDED_BY(_mutex);
};

}  // namespace duckdb
