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

#include <absl/synchronization/notification.h>

#include <memory>
#include <vector>

#include "iresearch/io/files/async_write_queue.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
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

class FailingSecondWrite final : public duckdb::AsyncWriteTarget {
 public:
  void Write(duckdb::data_ptr_t, duckdb::idx_t, duckdb::idx_t offset) final {
    all_queued.WaitForNotification();
    if (offset == 1) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_IO_ERROR), ERR_MSG("failed write"));
    }
  }

  absl::Notification all_queued;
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

TEST(AsyncWriteQueueTest, EveryRequestBehindAFailedOneIsTold) {
  FailingSecondWrite target;
  duckdb::ClientContext context;
  duckdb::AsyncWriteQueue queue{context, target, true, false};
  ASSERT_TRUE(queue.IsAsync());
  std::vector<duckdb::idx_t> told;
  const auto completion =
    [&](duckdb::idx_t offset, duckdb::idx_t size,
        duckdb::optional_ptr<const irs::pg::SqlErrorData> error) {
      told.push_back(offset);
      EXPECT_EQ(size, 1);
      EXPECT_EQ(static_cast<bool>(error), offset != 0);
      if (offset == 2) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("failed completion"));
      }
    };
  for (duckdb::idx_t offset = 0; offset < 4; ++offset) {
    queue.Submit(
      {std::make_unique<duckdb::StringPayload>("x"), offset, completion});
  }
  target.all_queued.Notify();
  EXPECT_THROW(queue.Close(), irs::IoError);
  EXPECT_EQ(told, (std::vector<duckdb::idx_t>{0, 1, 2, 3}));
}
