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

#include "iresearch/formats/ivf/cuda/payload_loader.hpp"

#include <utility>

#include "iresearch/formats/ivf/cuda/kernels/gather.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs::cuda {

PayloadLoader::PayloadLoader(Context& context, const IvfEncode& stage,
                             VectorCache cache)
  : _context{context},
    _column{*stage.rows},
    _d{stage.d},
    _cache{std::move(cache)},
    _batch{AllocateDevice<float>(size_t{kPayloadBatch} * _d,
                                 "allocating payload vectors")} {
  if (_cache.Size() == 0) {
    return;
  }
  const auto order = stage.assign_order;
  SDB_ASSERT(_cache.Size() == order.size());
  _order = AllocateDevice<uint32_t>(order.size(), "allocating the row order");
  CheckCuda(cudaMemcpyAsync(_order.get(), order.data(), order.size_bytes(),
                            cudaMemcpyHostToDevice, context.Stream()),
            "uploading the row order");
}

const float* PayloadLoader::Load(size_t first, uint32_t n) {
  SDB_ASSERT(n <= kPayloadBatch);
  if (_cache.Size() == 0) {
    CheckCuda(cudaMemcpyAsync(_batch.get(), _column.Read(first, n),
                              size_t{n} * _d * sizeof(float),
                              cudaMemcpyHostToDevice, _context.Stream()),
              "uploading payload vectors");
  } else {
    GatherRows(_cache.Rows(), _order.get() + first, n, _d, _batch.get(),
               _context.Stream());
    CheckCuda(cudaGetLastError(), "gathering cached vectors");
  }
  return _batch.get();
}

}  // namespace irs::cuda
