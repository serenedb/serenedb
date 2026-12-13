////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include <boost/asio/buffer.hpp>
#include <iresearch/common/message_buffer.hpp>

namespace irs::network {

class AsioBuffers {
 public:
  explicit AsioBuffers(duckdb::message::SequenceView view) : _view{view} {}

  class ConstIterator {
   public:
    using value_type = boost::asio::const_buffer;
    using difference_type = std::ptrdiff_t;
    using pointer = value_type*;
    using reference = value_type;
    using iterator_category = std::forward_iterator_tag;

    explicit ConstIterator(duckdb::message::SequenceView::ConstIterator it)
      : _it{it} {}

    ConstIterator& operator++() {
      ++_it;
      return *this;
    }
    ConstIterator operator++(int) {
      auto it = *this;
      ++_it;
      return it;
    }
    value_type operator*() const {
      const auto bytes = *_it;
      return {bytes.data(), bytes.size()};
    }
    bool operator==(const ConstIterator& other) const = default;

   private:
    duckdb::message::SequenceView::ConstIterator _it;
  };

  ConstIterator begin() const { return ConstIterator{_view.begin()}; }
  ConstIterator end() const { return ConstIterator{_view.end()}; }

 private:
  duckdb::message::SequenceView _view;
};

}  // namespace irs::network
