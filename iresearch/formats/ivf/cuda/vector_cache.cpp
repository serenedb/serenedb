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

#include "iresearch/formats/ivf/cuda/vector_cache.hpp"

#include <faiss/gpu/utils/DeviceUtils.h>

#include <algorithm>

#include "iresearch/formats/ivf/cuda/kernels/gather.hpp"
#include "iresearch/utils/assert.hpp"

namespace irs::cuda {

VectorCache::VectorCache(uint32_t d, size_t capacity, DeviceRows rows)
  : _d{d}, _capacity{capacity}, _rows{std::move(rows)} {
  faiss::gpu::DeviceScope scope{kDevice};
  _order = _context.Allocate(kEncodeBatch * sizeof(uint32_t));
  _gathered = _context.Allocate(Bytes(kEncodeBatch));
}

void VectorCache::Append(const float* rows, size_t n) {
  SDB_ASSERT(_size + n <= _capacity);
  faiss::gpu::DeviceScope scope{kDevice};
  CheckCuda(cudaMemcpyAsync(_rows.get() + _size * _d, rows, Bytes(n),
                            cudaMemcpyHostToDevice, _context.Stream()),
            "caching vectors");
  _context.Synchronize("caching vectors");
  _size += n;
}

void VectorCache::EncodePayload(QuantizerWriter& qw, duckdb::WriteStream& out,
                                std::span<const uint32_t> cache_rows) {
  faiss::gpu::DeviceScope scope{kDevice};
  if (!_encoder) {
    _encoder = MakeEncoder(_context, qw, _d);
  }
  _encoder->StartCluster();
  for (size_t off = 0; off < cache_rows.size();) {
    const auto ids = cache_rows.subspan(
      off, std::min<size_t>(kEncodeBatch, cache_rows.size() - off));
    off += ids.size();
    _encoder->Encode(qw, out, Gather(ids), static_cast<uint32_t>(ids.size()));
  }
}

void VectorCache::FinishPayload(QuantizerWriter& qw, duckdb::WriteStream& out) {
  if (!_encoder) {
    qw.Finish(out);
    return;
  }
  faiss::gpu::DeviceScope scope{kDevice};
  _encoder->Finish(qw, out);
}

const float* VectorCache::Gather(std::span<const uint32_t> ids) {
  SDB_ASSERT(!ids.empty() && ids.size() <= kEncodeBatch);
  CheckCuda(cudaMemcpyAsync(_order.get(), ids.data(), ids.size_bytes(),
                            cudaMemcpyHostToDevice, _context.Stream()),
            "uploading cache rows");
  auto* gathered = static_cast<float*>(_gathered.get());
  GatherRows(_rows.get(), static_cast<const uint32_t*>(_order.get()),
             static_cast<int32_t>(ids.size()), static_cast<int32_t>(_d),
             gathered, _context.Stream());
  CheckCuda(cudaGetLastError(), "gathering cached vectors");
  return gathered;
}

}  // namespace irs::cuda
