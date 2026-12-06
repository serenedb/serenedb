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

#include <absl/cleanup/cleanup.h>

#include "iresearch/formats/ivf/cuda/encoder.hpp"
#include "iresearch/formats/ivf/cuda/kernels/panorama.hpp"
#include "iresearch/formats/ivf/cuda/rotation.hpp"
#include "iresearch/utils/assert.hpp"

namespace irs::cuda {
namespace {

class PanoramaEncoder final : public Encoder {
 public:
  PanoramaEncoder(Context& context, uint32_t d, const PanoramaLayout& layout,
                  const float* rotation)
    : _context{context},
      _d{d},
      _shape{
        .batch_size = static_cast<int32_t>(layout.batch_size),
        .levels = static_cast<int32_t>(layout.levels),
        .level_width = static_cast<int32_t>(layout.level_width),
      },
      _rotation{context, d, rotation},
      _rotated{context.Allocate(Bytes(kEncodeBatch))},
      _tail{context.Allocate(Bytes(layout.batch_size))},
      _packed{context.Allocate(PackedFloats(MaxRows()) * sizeof(float))},
      _host{AllocatePinned<float>(PackedFloats(MaxRows()),
                                  "allocating the pinned Panorama payload")} {}

  void Encode(QuantizerWriter& qw, duckdb::WriteStream& out, const float* rows,
              uint32_t count) final {
    const auto n = static_cast<int32_t>(count);
    const int32_t total = _pending + n;
    const int32_t complete = total - total % _shape.batch_size;
    absl::Cleanup wait = [&] noexcept {
      cudaStreamSynchronize(_context.Stream());
    };
    auto* rotated = static_cast<float*>(_rotated.get());
    _rotation.Apply(rows, count, rotated);
    if (complete != 0) {
      Pack(rotated, complete, complete);
    }
    const int32_t consumed = complete == 0 ? 0 : complete - _pending;
    if (const int32_t rest = n - consumed; rest != 0) {
      const int32_t at = complete == 0 ? _pending : 0;
      CheckCuda(cudaMemcpyAsync(Tail() + static_cast<size_t>(at) * _d,
                                rotated + static_cast<size_t>(consumed) * _d,
                                Bytes(static_cast<size_t>(rest)),
                                cudaMemcpyDeviceToDevice, _context.Stream()),
                "keeping the partial Panorama batch");
    }
    std::move(wait).Cancel();
    _context.Synchronize("packing Panorama batches");
    _pending = total % _shape.batch_size;
    qw.WritePacked(out, {_host.get(), PackedFloats(complete)}, count);
  }

  void Finish(QuantizerWriter& qw, duckdb::WriteStream& out) final {
    if (_pending == 0) {
      qw.FinishPacked(out, {});
      return;
    }
    absl::Cleanup wait = [&] noexcept {
      cudaStreamSynchronize(_context.Stream());
    };
    Pack(nullptr, _pending, _shape.batch_size);
    std::move(wait).Cancel();
    _context.Synchronize("packing the last Panorama batch");
    _pending = 0;
    qw.FinishPacked(out, {_host.get(), PackedFloats(_shape.batch_size)});
  }

 private:
  size_t Bytes(size_t rows) const noexcept { return rows * _d * sizeof(float); }

  size_t PackedFloats(int32_t rows) const noexcept {
    return static_cast<size_t>(rows) *
           (size_t{1} + static_cast<size_t>(_shape.levels) + _d);
  }

  int32_t MaxRows() const noexcept {
    const auto batch = static_cast<int32_t>(kEncodeBatch);
    return (_shape.batch_size - 1 + batch) / _shape.batch_size *
           _shape.batch_size;
  }

  float* Tail() noexcept { return static_cast<float*>(_tail.get()); }

  void Pack(const float* rows, int32_t valid_rows, int32_t output_rows) {
    PackPanorama(_shape, static_cast<int32_t>(_d), Tail(), _pending, rows,
                 valid_rows, output_rows, static_cast<float*>(_packed.get()),
                 _context.Stream());
    CheckCuda(cudaGetLastError(), "packing Panorama batches");
    CheckCuda(cudaMemcpyAsync(_host.get(), _packed.get(),
                              PackedFloats(output_rows) * sizeof(float),
                              cudaMemcpyDeviceToHost, _context.Stream()),
              "downloading Panorama batches");
  }

  Context& _context;
  uint32_t _d;
  PanoramaShape _shape;
  Rotation _rotation;
  faiss::gpu::GpuMemoryReservation _rotated;
  faiss::gpu::GpuMemoryReservation _tail;
  faiss::gpu::GpuMemoryReservation _packed;
  Pinned<float> _host;
  int32_t _pending = 0;
};

}  // namespace

std::unique_ptr<Encoder> MakePanoramaEncoder(Context& context, uint32_t d,
                                             const PanoramaLayout& layout,
                                             const float* rotation) {
  SDB_ASSERT(rotation);
  return std::make_unique<PanoramaEncoder>(context, d, layout, rotation);
}

}  // namespace irs::cuda
