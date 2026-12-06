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

#include "iresearch/formats/ivf/cuda/panorama_packer.hpp"

#include <absl/cleanup/cleanup.h>

#include <utility>

#include "iresearch/formats/ivf/cuda/kernels/panorama.hpp"
#include "iresearch/formats/ivf/cuda/payload_loader.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs::cuda {
namespace {

size_t MaxPackedRows(const PanoramaShape& shape) {
  const uint32_t rows = shape.batch_size - 1 + kPayloadBatch;
  return rows - rows % shape.batch_size;
}

}  // namespace

PanoramaPacker::PanoramaPacker(Context& context, uint32_t d,
                               const PanoramaShape& shape,
                               const float* rotation)
  : _context{context},
    _d{d},
    _shape{shape},
    _rotation{context, d, rotation},
    _rotated{AllocateDevice<float>(size_t{kPayloadBatch} * d,
                                   "allocating rotated vectors")},
    _tail{AllocateDevice<float>(size_t{shape.batch_size} * d,
                                "allocating the partial Panorama batch")},
    _packed{AllocateDevice<float>(PackedFloats(MaxPackedRows(shape)),
                                  "allocating Panorama batches")},
    _host{AllocatePinned<float>(PackedFloats(MaxPackedRows(shape)),
                                "allocating pinned Panorama batches")} {}

std::span<const float> PanoramaPacker::Pack(const float* rows, uint32_t n) {
  SDB_ASSERT(n <= kPayloadBatch);
  const uint32_t total = _pending + n;
  const uint32_t rest = total % _shape.batch_size;
  const uint32_t packed = total - rest;
  _rotation.Apply(rows, n, _rotated.get());
  if (packed != 0) {
    PackBatches(_rotated.get(), packed, packed);
    _pending = 0;
  }
  if (const uint32_t kept = rest - _pending; kept != 0) {
    CheckCuda(cudaMemcpyAsync(_tail.get() + size_t{_pending} * _d,
                              _rotated.get() + size_t{n - kept} * _d,
                              size_t{kept} * _d * sizeof(float),
                              cudaMemcpyDeviceToDevice, _context.Stream()),
              "keeping the partial Panorama batch");
    _pending = rest;
  }
  return {_host.get(), PackedFloats(packed)};
}

std::span<const float> PanoramaPacker::Finish() {
  if (_pending == 0) {
    return {};
  }
  PackBatches(nullptr, _pending, _shape.batch_size);
  _pending = 0;
  return {_host.get(), PackedFloats(_shape.batch_size)};
}

////////////////////////////////////////////////////////////////////////////////

void PanoramaPacker::PackBatches(const float* rows, uint32_t filled,
                                 uint32_t packed) {
  absl::Cleanup wait = [&] noexcept {
    cudaStreamSynchronize(_context.Stream());
  };
  PackPanorama(_shape, _d, _tail.get(), _pending, rows, filled, packed,
               _packed.get(), _context.Stream());
  CheckCuda(cudaGetLastError(), "packing Panorama batches");
  CheckCuda(cudaMemcpyAsync(_host.get(), _packed.get(),
                            PackedFloats(packed) * sizeof(float),
                            cudaMemcpyDeviceToHost, _context.Stream()),
            "downloading Panorama batches");
  std::move(wait).Cancel();
  _context.Synchronize("packing Panorama batches");
}

}  // namespace irs::cuda
