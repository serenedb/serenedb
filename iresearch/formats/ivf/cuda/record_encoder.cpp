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
#include "iresearch/formats/ivf/cuda/kernels/osq.hpp"
#include "iresearch/formats/ivf/cuda/kernels/pq.hpp"
#include "iresearch/formats/ivf/cuda/kernels/tq.hpp"

namespace irs::cuda {
namespace {

class RecordEncoder : public Encoder {
 public:
  void Encode(QuantizerWriter& qw, duckdb::WriteStream& out, const float* rows,
              uint32_t count) final {
    const size_t bytes = size_t{count} * _record_size;
    absl::Cleanup wait = [&] noexcept {
      cudaStreamSynchronize(_context.Stream());
    };
    Launch(rows, count);
    CheckCuda(cudaGetLastError(), "encoding cached vectors");
    CheckCuda(cudaMemcpyAsync(_host.get(), _records.get(), bytes,
                              cudaMemcpyDeviceToHost, _context.Stream()),
              "downloading encoded records");
    std::move(wait).Cancel();
    _context.Synchronize("encoding cached vectors");
    qw.WriteRecords(out, {_host.get(), bytes});
  }

  void Finish(QuantizerWriter& qw, duckdb::WriteStream& out) final {
    qw.Finish(out);
  }

 protected:
  RecordEncoder(Context& context, size_t centroid_size, uint32_t record_size)
    : _context{context},
      _record_size{record_size},
      _centroid{context.Allocate(centroid_size * sizeof(float))},
      _records{context.Allocate(size_t{kEncodeBatch} * record_size)},
      _host{AllocatePinned<uint8_t>(size_t{kEncodeBatch} * record_size,
                                    "allocating the pinned encoded records")} {}

  void UploadCentroid(std::span<const float> centroid) {
    CheckCuda(
      cudaMemcpyAsync(_centroid.get(), centroid.data(), centroid.size_bytes(),
                      cudaMemcpyHostToDevice, _context.Stream()),
      "uploading the cluster centroid");
  }

  cudaStream_t Stream() const noexcept { return _context.Stream(); }

  const float* Centroid() noexcept {
    return static_cast<const float*>(_centroid.get());
  }

  uint8_t* Records() noexcept { return static_cast<uint8_t*>(_records.get()); }

 private:
  virtual void Launch(const float* rows, uint32_t count) = 0;

  Context& _context;
  uint32_t _record_size;
  faiss::gpu::GpuMemoryReservation _centroid;
  faiss::gpu::GpuMemoryReservation _records;
  Pinned<uint8_t> _host;
};

class OsqEncoder final : public RecordEncoder {
 public:
  OsqEncoder(Context& context, const OsqEncoding& osq)
    : RecordEncoder{context, osq.centroid.size(), osq.params.record_size},
      _osq{osq} {}

  void StartCluster() final { UploadCentroid(_osq.centroid); }

 private:
  void Launch(const float* rows, uint32_t count) final {
    EncodeOsq(_osq.params, Centroid(), rows, count, Records(), Stream());
  }

  const OsqEncoding& _osq;
};

class TqEncoder final : public RecordEncoder {
 public:
  TqEncoder(Context& context, const TqEncoding& tq)
    : RecordEncoder{context, tq.params.rd, tq.params.record_size},
      _tq{tq},
      _signs{context.Upload(tq.signs, "uploading the TurboQuant signs")},
      _perms{context.Upload(tq.perms, "uploading the TurboQuant mixing")},
      _hi{context.Upload(tq.hi, "uploading the TurboQuant tables")},
      _lo{context.Upload(tq.lo, "uploading the TurboQuant tables")} {
    context.Synchronize("uploading the TurboQuant tables");
  }

  void StartCluster() final { UploadCentroid(_tq.centroid); }

 private:
  void Launch(const float* rows, uint32_t count) final {
    const TqTables tables{
      .signs = static_cast<const float*>(_signs.get()),
      .perms = static_cast<const uint32_t*>(_perms.get()),
      .hi = static_cast<const float*>(_hi.get()),
      .lo = static_cast<const float*>(_lo.get()),
    };
    EncodeTq(_tq.params, tables, Centroid(), rows, count, Records(), Stream());
  }

  const TqEncoding& _tq;
  faiss::gpu::GpuMemoryReservation _signs;
  faiss::gpu::GpuMemoryReservation _perms;
  faiss::gpu::GpuMemoryReservation _hi;
  faiss::gpu::GpuMemoryReservation _lo;
};

class PqEncoder final : public RecordEncoder {
 public:
  PqEncoder(Context& context, const PqEncoding& pq)
    : RecordEncoder{context, pq.params.d, pq.params.record_size},
      _pq{pq},
      _codebook{context.Upload(pq.codebook, "uploading the PQ codebooks")} {
    context.Synchronize("uploading the PQ codebooks");
  }

  void StartCluster() final { UploadCentroid(_pq.centroid); }

 private:
  void Launch(const float* rows, uint32_t count) final {
    EncodePq(_pq.params, static_cast<const float*>(_codebook.get()), Centroid(),
             rows, count, Records(), Stream());
  }

  const PqEncoding& _pq;
  faiss::gpu::GpuMemoryReservation _codebook;
};

}  // namespace

std::unique_ptr<Encoder> MakeOsqEncoder(Context& context,
                                        const OsqEncoding& osq) {
  return std::make_unique<OsqEncoder>(context, osq);
}

std::unique_ptr<Encoder> MakeTqEncoder(Context& context, const TqEncoding& tq) {
  return std::make_unique<TqEncoder>(context, tq);
}

std::unique_ptr<Encoder> MakePqEncoder(Context& context, const PqEncoding& pq) {
  return std::make_unique<PqEncoder>(context, pq);
}

}  // namespace irs::cuda
