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

#include <absl/synchronization/mutex.h>

#include <memory>
#include <utility>
#include <vector>

#include "iresearch/formats/column/codecs/distinct_texts.hpp"
#include "iresearch/utils/encoding/number_writer.hpp"
#include "iresearch/utils/encoding/text_writer.hpp"
#include "iresearch/utils/sort/keys.hpp"
#include "iresearch/utils/sort/radix_sort.hpp"

namespace irs::codecs {

struct Encoder {
  encoding::NumberWriter numbers;
  encoding::TextWriter texts{numbers};
  DistinctTexts distinct;
  ordering::SortBuffer<ordering::WordRow> sorting;
  encoding::Buffer bytes;
};

class EncoderPool {
 public:
  class Lease {
   public:
    explicit Lease(EncoderPool& pool) : _pool{pool}, _encoder{pool.Take()} {}
    ~Lease() { _pool.Return(std::move(_encoder)); }

    Lease(const Lease&) = delete;
    Lease& operator=(const Lease&) = delete;

    Encoder& operator*() const noexcept { return *_encoder; }
    Encoder* operator->() const noexcept { return _encoder.get(); }

   private:
    EncoderPool& _pool;
    std::unique_ptr<Encoder> _encoder;
  };

 private:
  std::unique_ptr<Encoder> Take() {
    {
      const absl::MutexLock lock{_mutex};
      if (!_idle.empty()) {
        auto encoder = std::move(_idle.back());
        _idle.pop_back();
        return encoder;
      }
    }
    return std::make_unique<Encoder>();
  }

  void Return(std::unique_ptr<Encoder> encoder) {
    const absl::MutexLock lock{_mutex};
    _idle.push_back(std::move(encoder));
  }

  absl::Mutex _mutex;
  std::vector<std::unique_ptr<Encoder>> _idle ABSL_GUARDED_BY(_mutex);
};

}  // namespace irs::codecs
