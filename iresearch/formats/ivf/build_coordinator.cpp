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

#include "iresearch/formats/ivf/build_coordinator.hpp"

#include <absl/functional/function_ref.h>

#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/formats/ivf/build_backend_cpu.hpp"
#include "iresearch/utils/log/log.hpp"

namespace irs {

template<typename Stage>
void IvfBuildCoordinator::Step<Stage>::Run(
  absl::FunctionRef<void(Strategy&)> work) {
  try {
    if (!_strategy) {
      _strategy = _coordinator._backend->Make(_stage);
    }
    work(*_strategy);
    return;
  } catch (const IvfBackendException& e) {
    _strategy.reset();
    _coordinator.OnBackendError(Stage::kName, e);
  }
  _strategy = CpuIvfBuildBackend{}.Make(_stage);
  work(*_strategy);
}

////////////////////////////////////////////////////////////////////////////////

IvfClusters IvfBuildCoordinator::TrainerProxy::Train(
  std::span<const float> rows, uint32_t k, uint32_t niter, uint32_t seed) {
  IvfClusters clusters;
  _step.Run([&](IvfTrainer& trainer) {
    clusters = trainer.Train(rows, k, niter, seed);
  });
  return clusters;
}

AssignedCentroids IvfBuildCoordinator::AssignerProxy::Assign(
  std::span<float> rows, std::span<std::span<const float>> centroids_out) {
  AssignedCentroids assigned;
  _step.Run([&](IvfAssigner& assigner) {
    assigned = assigner.Assign(rows, centroids_out);
  });
  return assigned;
}

void IvfBuildCoordinator::EncoderProxy::Encode(duckdb::WriteStream& out,
                                               size_t first, size_t n) {
  _step.Run([&](IvfEncoder& encoder) { encoder.Encode(out, first, n); });
}

void IvfBuildCoordinator::EncoderProxy::Finish(duckdb::WriteStream& out) {
  _step.Run([&](IvfEncoder& encoder) { encoder.Finish(out); });
}

////////////////////////////////////////////////////////////////////////////////

IvfBuildCoordinator::IvfBuildCoordinator(
  std::unique_ptr<IvfBuildBackend> backend)
  : _backend{std::move(backend)} {}

std::unique_ptr<IvfTrainer> IvfBuildCoordinator::MakeTrainer(
  const IvfTrain& stage) {
  return std::make_unique<TrainerProxy>(*this, stage);
}

std::unique_ptr<IvfAssigner> IvfBuildCoordinator::MakeAssigner(
  const IvfAssign& stage) {
  return std::make_unique<AssignerProxy>(*this, stage);
}

std::unique_ptr<IvfEncoder> IvfBuildCoordinator::MakeEncoder(
  const IvfEncode& stage) {
  return std::make_unique<EncoderProxy>(*this, stage);
}

void IvfBuildCoordinator::OnBackendError(std::string_view stage,
                                         const IvfBackendException& error) {
  if (error.OutOfMemory()) {
    SDB_WARN(IRESEARCH, "IVF build runs the ", stage,
             " stage on the CPU: ", error.what());
    return;
  }
  SDB_WARN(IRESEARCH, "IVF build continues on the CPU: ", error.what());
  _backend = std::make_unique<CpuIvfBuildBackend>();
}

}  // namespace irs
