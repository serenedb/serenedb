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

#include "iresearch/formats/ivf/build_backend.hpp"
#include "iresearch/formats/ivf/cuda/vector_cache.hpp"

namespace irs {

class CudaIvfBuildBackend final : public IvfBuildBackend {
 public:
  static bool Available();

  std::unique_ptr<IvfTrainer> Make(const IvfTrain& stage) final;

  std::unique_ptr<IvfAssigner> Make(const IvfAssign& stage) final;

  std::unique_ptr<IvfEncoder> Make(const IvfEncode& stage) final;

 private:
  cuda::VectorCache _cache;
};

}  // namespace irs
