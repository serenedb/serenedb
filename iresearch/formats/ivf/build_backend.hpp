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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/formats/ivf/quantizer.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/serializer/write_stream.hpp"

namespace irs {

class CentroidsBuilder;

class IvfBackendException : public std::runtime_error {
 public:
  explicit IvfBackendException(const std::string& what,
                               bool out_of_memory = false)
    : std::runtime_error{what}, _out_of_memory{out_of_memory} {}

  bool OutOfMemory() const noexcept { return _out_of_memory; }

 private:
  bool _out_of_memory;
};

struct IvfClusters {
  std::vector<float> centroids;
  std::vector<uint32_t> assigned;
};

struct AssignedCentroids {
  std::vector<size_t> ids;
  std::vector<size_t> perm;
};

class IvfPayloadRows {
 public:
  virtual ~IvfPayloadRows() = default;

  virtual const float* Read(size_t first, size_t n) = 0;
};

////////////////////////////////////////////////////////////////////////////////

class IvfTrainer {
 public:
  virtual ~IvfTrainer() = default;

  virtual IvfClusters Train(std::span<const float> rows, uint32_t k,
                            uint32_t niter, uint32_t seed) = 0;
};

class IvfAssigner {
 public:
  virtual ~IvfAssigner() = default;

  virtual AssignedCentroids Assign(
    std::span<float> rows, std::span<std::span<const float>> centroids_out) = 0;
};

class IvfEncoder {
 public:
  virtual ~IvfEncoder() = default;

  virtual void Encode(duckdb::WriteStream& out, size_t first, size_t n) = 0;

  virtual void Finish(duckdb::WriteStream& out) = 0;
};

////////////////////////////////////////////////////////////////////////////////

struct IvfTrain {
  using Strategy = IvfTrainer;
  static constexpr std::string_view kName = "training";

  VectorMetric metric;
  uint32_t d;
};

struct IvfAssign {
  using Strategy = IvfAssigner;
  static constexpr std::string_view kName = "assignment";

  VectorMetric metric;
  uint32_t d;
  const CentroidsBuilder* tree;
  size_t max_rows;
  std::span<float> buffer;
};

struct IvfEncode {
  using Strategy = IvfEncoder;
  static constexpr std::string_view kName = "encoding";

  uint32_t d;
  QuantizerWriter* qw;
  IvfPayloadRows* rows;
  std::span<const doc_id_t> docs;
};

////////////////////////////////////////////////////////////////////////////////

class IvfBuildBackend {
 public:
  virtual ~IvfBuildBackend() = default;

  virtual std::unique_ptr<IvfTrainer> Make(const IvfTrain& stage) = 0;

  virtual std::unique_ptr<IvfAssigner> Make(const IvfAssign& stage) = 0;

  virtual std::unique_ptr<IvfEncoder> Make(const IvfEncode& stage) = 0;
};

std::unique_ptr<IvfBuildBackend> MakeIvfBuildBackend(const AnnInfo& info);

}  // namespace irs
