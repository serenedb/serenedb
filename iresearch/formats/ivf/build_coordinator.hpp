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

#include <absl/functional/function_ref.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string_view>
#include <type_traits>
#include <vector>

#include "iresearch/formats/ivf/build_backend.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"

namespace irs {

class IvfBuildCoordinator {
 public:
  explicit IvfBuildCoordinator(std::unique_ptr<IvfBuildBackend> backend);

  IvfBuildCoordinator(const IvfBuildCoordinator&) = delete;
  IvfBuildCoordinator& operator=(const IvfBuildCoordinator&) = delete;

  std::unique_ptr<IvfTrainer> MakeTrainer(const IvfTrain& stage);

  std::unique_ptr<IvfAssigner> MakeAssigner(const IvfAssign& stage);

  std::unique_ptr<IvfEncoder> MakeEncoder(const IvfEncode& stage);

 private:
  template<typename Stage>
  class Step;

  class TrainerProxy;
  class AssignerProxy;
  class EncoderProxy;

  void OnBackendError(std::string_view stage, const IvfBackendException& error);

  std::unique_ptr<IvfBuildBackend> _backend;
};

////////////////////////////////////////////////////////////////////////////////

template<typename Stage>
class IvfBuildCoordinator::Step {
  static_assert(std::is_same_v<Stage, IvfTrain> ||
                std::is_same_v<Stage, IvfAssign> ||
                std::is_same_v<Stage, IvfEncode>);

 public:
  using Strategy = typename Stage::Strategy;

  Step(IvfBuildCoordinator& coordinator, const Stage& stage)
    : _coordinator{coordinator}, _stage{stage} {}

  void Run(absl::FunctionRef<void(Strategy&)> work);

 private:
  IvfBuildCoordinator& _coordinator;
  Stage _stage;
  std::unique_ptr<Strategy> _strategy;
};

////////////////////////////////////////////////////////////////////////////////

class IvfBuildCoordinator::TrainerProxy final : public IvfTrainer {
 public:
  TrainerProxy(IvfBuildCoordinator& coordinator, const IvfTrain& stage)
    : _step{coordinator, stage} {}

  IvfClusters Train(std::span<const float> rows, uint32_t k, uint32_t niter,
                    uint32_t seed) final;

 private:
  Step<IvfTrain> _step;
};

class IvfBuildCoordinator::AssignerProxy final : public IvfAssigner {
 public:
  AssignerProxy(IvfBuildCoordinator& coordinator, const IvfAssign& stage)
    : _step{coordinator, stage} {}

  AssignedCentroids Assign(
    std::span<float> rows,
    std::span<std::span<const float>> centroids_out) final;

 private:
  Step<IvfAssign> _step;
};

class IvfBuildCoordinator::EncoderProxy final : public IvfEncoder {
 public:
  EncoderProxy(IvfBuildCoordinator& coordinator, const IvfEncode& stage)
    : _step{coordinator, stage} {}

  void Encode(duckdb::WriteStream& out, size_t first, size_t n) final;

  void Finish(duckdb::WriteStream& out) final;

 private:
  Step<IvfEncode> _step;
};

}  // namespace irs
