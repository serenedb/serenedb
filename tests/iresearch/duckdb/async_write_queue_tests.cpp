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

#include <iresearch/common/exception.hpp>
#include <iresearch/common/serializer/async_write_queue.hpp>
#include <iresearch/main/client_context.hpp>
#include <iresearch/main/connection.hpp>
#include <iresearch/runtime/runtime.hpp>
#include <memory>
#include <vector>

#include "tests_shared.hpp"

namespace {

class RemoteTarget final : public duckdb::ManagedAsyncWriteStreamTarget {
 public:
  duckdb::FileWriteMode GetWriteMode() final {
    return duckdb::FileWriteMode::CONCURRENT_SEQUENTIAL;
  }
  bool IsLocalFile() final { return false; }
  void Write(duckdb::data_ptr_t, duckdb::idx_t, duckdb::idx_t) final {}
  void Write(duckdb::data_ptr_t, duckdb::idx_t) final {}
};

class HalfRequest final : public duckdb::AsyncWritePayload {
 public:
  static constexpr duckdb::idx_t kSize =
    duckdb::AsyncWriteConfig::REMOTE_COALESCE_THRESHOLD / 2;

  explicit HalfRequest(bool readable) : _bytes(readable ? kSize : 0) {}

  duckdb::data_ptr_t Ptr() final {
    if (_bytes.empty()) {
      throw duckdb::IOException("unreadable payload");
    }
    return _bytes.data();
  }
  duckdb::idx_t Size() const final { return kSize; }

 private:
  std::vector<duckdb::data_t> _bytes;
};

}  // namespace

TEST(AsyncWriteQueueTest, ARequestThatCannotBeMergedFailsTheStream) {
  auto connection = irs::Runtime::Get().CreateConnection();
  RemoteTarget target;
  duckdb::ManagedAsyncWriteStreamQueue queue{*connection->context, target};
  queue.RegisterWrite(std::make_unique<HalfRequest>(true), 0);
  EXPECT_FALSE(queue.HasError());
  EXPECT_THROW(queue.RegisterWrite(std::make_unique<HalfRequest>(false),
                                   HalfRequest::kSize),
               duckdb::IOException);
  EXPECT_TRUE(queue.HasError());
  EXPECT_THROW(queue.RegisterWrite(std::make_unique<HalfRequest>(true),
                                   2 * HalfRequest::kSize),
               duckdb::IOException);
  EXPECT_THROW(queue.AbortWrites(), duckdb::IOException);
}
