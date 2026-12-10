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

#include <cstdint>
#include <duckdb/common/serializer/write_stream.hpp>
#include <duckdb/common/vector_size.hpp>
#include <memory>

#include "iresearch/formats/ivf/cuda/runtime.hpp"
#include "iresearch/formats/ivf/quantizer.hpp"

namespace irs::cuda {

inline constexpr uint32_t kEncodeBatch = STANDARD_VECTOR_SIZE;

class Encoder {
 public:
  virtual ~Encoder() = default;

  virtual void StartCluster() {}

  virtual void Encode(QuantizerWriter& qw, duckdb::WriteStream& out,
                      const float* rows, uint32_t count) = 0;

  virtual void Finish(QuantizerWriter& qw, duckdb::WriteStream& out) = 0;
};

std::unique_ptr<Encoder> MakeEncoder(Context& context,
                                     const QuantizerWriter& qw, uint32_t d);

std::unique_ptr<Encoder> MakePanoramaEncoder(Context& context, uint32_t d,
                                             const PanoramaLayout& layout,
                                             const float* rotation);

std::unique_ptr<Encoder> MakeOsqEncoder(Context& context,
                                        const OsqEncoding& osq);

std::unique_ptr<Encoder> MakeTqEncoder(Context& context, const TqEncoding& tq);

std::unique_ptr<Encoder> MakePqEncoder(Context& context, const PqEncoding& pq);

}  // namespace irs::cuda
