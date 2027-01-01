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

#include <memory>

#include "iresearch/io/files/async_write_queue.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"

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

class UnreadableHalf final : public duckdb::AsyncWritePayload {
 public:
  static constexpr duckdb::idx_t kSize =
    duckdb::AsyncWriteConfig::REMOTE_COALESCE_THRESHOLD / 2;

  duckdb::data_ptr_t Ptr() final {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR), ERR_MSG("unreadable payload"));
  }
  duckdb::idx_t Size() const final { return kSize; }
};

}  // namespace

TEST(AsyncWriteQueueTest, ARequestThatCannotBeMergedFailsTheStream) {
  RemoteTarget target;
  duckdb::ClientContext context;
  duckdb::ManagedAsyncWriteStreamQueue queue{context, target};
  queue.RegisterWrite(std::make_unique<UnreadableHalf>(), 0);
  EXPECT_THROW(queue.RegisterWrite(std::make_unique<UnreadableHalf>(),
                                   UnreadableHalf::kSize),
               irs::IoError);
}
