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

#include "iresearch/formats/ivf/cuda/encoder.hpp"

#include <absl/cleanup/cleanup.h>

#include <vector>

#include "iresearch/formats/ivf/cuda/kernels/tq.hpp"
#include "iresearch/formats/ivf/cuda/rotation.hpp"

namespace irs::cuda {
namespace {

class HostEncoder final : public Encoder {
 public:
  HostEncoder(Context& context, uint32_t d, const float* rotation)
    : _context{context}, _d{d} {
    if (rotation) {
      _rotation = std::make_unique<Rotation>(context, d, rotation);
      _rotated = context.Allocate(size_t{kEncodeBatch} * d * sizeof(float));
    }
  }

  void Encode(QuantizerWriter& qw, duckdb::WriteStream& out, const float* rows,
              uint32_t count) final {
    absl::Cleanup wait = [&] noexcept {
      cudaStreamSynchronize(_context.Stream());
    };
    if (_rotation) {
      auto* rotated = static_cast<float*>(_rotated.get());
      _rotation->Apply(rows, count, rotated);
      rows = rotated;
    }
    _host.resize(size_t{count} * _d);
    CheckCuda(cudaMemcpyAsync(_host.data(), rows, _host.size() * sizeof(float),
                              cudaMemcpyDeviceToHost, _context.Stream()),
              "downloading cached vectors");
    std::move(wait).Cancel();
    _context.Synchronize("gathering cached vectors");
    if (_rotation) {
      qw.EncodeRotated(out, _host.data(), count);
    } else {
      qw.Encode(out, _host.data(), count);
    }
  }

  void Finish(QuantizerWriter& qw, duckdb::WriteStream& out) final {
    qw.Finish(out);
  }

 private:
  Context& _context;
  uint32_t _d;
  std::unique_ptr<Rotation> _rotation;
  faiss::gpu::GpuMemoryReservation _rotated;
  std::vector<float> _host;
};

}  // namespace

std::unique_ptr<Encoder> MakeEncoder(Context& context,
                                     const QuantizerWriter& qw, uint32_t d) {
  if (const auto* osq = qw.Osq()) {
    return MakeOsqEncoder(context, *osq);
  }
  if (const auto* tq = qw.Tq(); tq && tq->params.rd <= kTqMaxRotatedDim) {
    return MakeTqEncoder(context, *tq);
  }
  if (const auto* pq = qw.Pq()) {
    return MakePqEncoder(context, *pq);
  }
  if (const auto* layout = qw.PackedLayout()) {
    return MakePanoramaEncoder(context, d, *layout, qw.Rotation());
  }
  return std::make_unique<HostEncoder>(context, d, qw.Rotation());
}

}  // namespace irs::cuda
