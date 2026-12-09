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

#include "iresearch/formats/ivf/build_backend.hpp"
#include "iresearch/formats/ivf/cuda/encoder.hpp"
#include "iresearch/formats/ivf/cuda/runtime.hpp"

namespace irs::cuda {

class VectorCache final : public IvfVectorCache {
 public:
  VectorCache(uint32_t d, size_t capacity, DeviceRows rows);

  void Append(const float* rows, size_t n) final;

  void EncodePayload(QuantizerWriter& qw, duckdb::WriteStream& out,
                     std::span<const uint32_t> cache_rows) final;

  void FinishPayload(QuantizerWriter& qw, duckdb::WriteStream& out) final;

 private:
  const float* Gather(std::span<const uint32_t> ids);

  size_t Bytes(size_t rows) const noexcept { return rows * _d * sizeof(float); }

  uint32_t _d;
  size_t _capacity;
  size_t _size = 0;
  DeviceRows _rows;
  Context _context;
  faiss::gpu::GpuMemoryReservation _order;
  faiss::gpu::GpuMemoryReservation _gathered;
  std::unique_ptr<Encoder> _encoder;
};

}  // namespace irs::cuda
