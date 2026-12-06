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

#include "iresearch/formats/ivf/build_backend_cpu.hpp"

#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/formats/ivf/clustering.hpp"

namespace irs {
namespace {

class CpuTrainerStrategy final : public IvfTrainer {
 public:
  explicit CpuTrainerStrategy(const IvfTrain& stage) : _stage{stage} {}

  IvfClusters Train(std::span<const float> rows, uint32_t k, uint32_t niter,
                    uint32_t seed) final {
    const auto [metric, d] = _stage;
    const size_t n = rows.size() / d;
    if (_rotation.empty() && UsesSuperKMeans(metric, n, k, d)) {
      _rotation = MakeRotation(d, seed);
    }
    IvfClusters clusters{
      .centroids = TrainCentroids(
        metric, rows.data(), n, k, d, seed, niter, /*nredo=*/1,
        ClusteringAlgo::Auto, _rotation.empty() ? nullptr : _rotation.data()),
    };
    AssignNearestRows(metric, rows.data(), n, clusters.centroids.data(),
                      static_cast<uint32_t>(clusters.centroids.size() / d), d,
                      clusters.assigned);
    return clusters;
  }

 private:
  IvfTrain _stage;
  std::vector<float> _rotation;
};

class CpuAssignerStrategy final : public IvfAssigner {
 public:
  explicit CpuAssignerStrategy(const IvfAssign& stage) : _stage{stage} {}

  void Assign(std::span<const float> rows, std::vector<uint32_t>& out) final {
    const auto& centroids = _stage.centroids;
    const uint32_t d = _stage.d;
    AssignNearestRows(_stage.metric, rows.data(), rows.size() / d,
                      centroids.data(),
                      static_cast<uint32_t>(centroids.size() / d), d, out);
  }

 private:
  IvfAssign _stage;
};

class CpuEncoderStrategy final : public IvfEncoder {
 public:
  explicit CpuEncoderStrategy(const IvfEncode& stage)
    : _qw{*stage.qw},
      _rows{*stage.rows},
      _count{stage.assign_order.size()},
      _unread{_qw.PendingLanes()} {}

  void Encode(duckdb::WriteStream& out, size_t first, size_t n) final {
    ReadPending(first);
    _qw.Encode(out, _rows.Read(first, n), n);
  }

  void Finish(duckdb::WriteStream& out) final {
    ReadPending(_count);
    _qw.Finish(out);
  }

 private:
  void ReadPending(size_t end) {
    if (_unread != 0) {
      _qw.Restage(_rows.Read(end - _unread, _unread));
      _unread = 0;
    }
  }

  QuantizerWriter& _qw;
  IvfPayloadRows& _rows;
  size_t _count;
  uint32_t _unread;
};

}  // namespace

////////////////////////////////////////////////////////////////////////////////

std::unique_ptr<IvfTrainer> CpuIvfBuildBackend::Make(const IvfTrain& stage) {
  return std::make_unique<CpuTrainerStrategy>(stage);
}

std::unique_ptr<IvfAssigner> CpuIvfBuildBackend::Make(const IvfAssign& stage) {
  return std::make_unique<CpuAssignerStrategy>(stage);
}

std::unique_ptr<IvfEncoder> CpuIvfBuildBackend::Make(const IvfEncode& stage) {
  return std::make_unique<CpuEncoderStrategy>(stage);
}

}  // namespace irs
