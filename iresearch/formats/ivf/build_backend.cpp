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

#include "iresearch/formats/ivf/build_backend.hpp"

#include "iresearch/formats/ivf/build_backend_cpu.hpp"
#include "iresearch/utils/log/log.hpp"

#ifdef SDB_IVF_BUILD_CUDA
#include "iresearch/formats/ivf/build_backend_cuda.hpp"
#endif

namespace irs {

std::unique_ptr<IvfBuildBackend> MakeIvfBuildBackend(
  [[maybe_unused]] const AnnInfo& info, [[maybe_unused]] uint32_t d) {
#ifdef SDB_IVF_BUILD_CUDA
  if (info.metric == VectorMetric::InnerProduct &&
      info.quant.kind == VectorQuantization::None &&
      CudaIvfBuildBackend::Available()) {
    return std::make_unique<CudaIvfBuildBackend>(d);
  }
#endif
  return std::make_unique<CpuIvfBuildBackend>();
}

////////////////////////////////////////////////////////////////////////////////

void RunWithCpuFallback(std::unique_ptr<IvfBuildBackend>& backend,
                        absl::FunctionRef<void(IvfBuildBackend&)> work) {
  try {
    work(*backend);
    return;
  } catch (const IvfBackendException& e) {
    SDB_WARN(IRESEARCH, "IVF build continues on the CPU: ", e.what());
  }
  backend = std::make_unique<CpuIvfBuildBackend>();
  work(*backend);
}

}  // namespace irs
