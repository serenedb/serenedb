////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2016 by EMC Corporation, All Rights Reserved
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
/// Copyright holder is EMC Corporation
///
/// @author Andrey Abramov
/// @author Vasiliy Nabatchikov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/analysis/token_attributes.hpp"
#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/index/segment/session.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "tests/iresearch/hook_file_system.hpp"
#include "tests/iresearch/index/assert_format.hpp"
#include "tests/iresearch/index/doc_generator.hpp"
#include "tests/iresearch/postings_cursor.hpp"
#include "tests/iresearch/tests_param.hpp"
#include "tests/iresearch/tests_shared.hpp"

namespace irs {

struct TermAttr;

}

namespace tests {

enum OpenMode : uint8_t {
  kOmCreate = 1,
  kOmAppend = 2,
};

constexpr OpenMode operator|(OpenMode lhs, OpenMode rhs) noexcept {
  return static_cast<OpenMode>(static_cast<uint8_t>(lhs) |
                               static_cast<uint8_t>(rhs));
}

constexpr OpenMode& operator|=(OpenMode& lhs, OpenMode rhs) noexcept {
  return lhs = lhs | rhs;
}

struct BlockingFileSystem : HookFileSystem {
  explicit BlockingFileSystem(const std::string& blocker)
    : HookFileSystem{irs::Runtime::Get().Files()}, blocker(blocker) {}

  void OnCreated(std::string_view name) final {
    if (name == blocker) {
      {
        auto guard = std::unique_lock(policy_lock);
        created = true;
        policy_applied.notify_all();
      }

      // wait for intermediate commits to be applied
      auto guard = std::unique_lock(intermediate_commits_lock);
    }
  }

  void wait_for_blocker() {
    auto policy_guard = std::unique_lock(policy_lock);
    while (!created) {
      policy_applied.wait_for(policy_guard, std::chrono::seconds{1});
    }
  }

  std::string blocker;
  std::mutex policy_lock;
  std::condition_variable policy_applied;
  bool created = false;
  std::mutex intermediate_commits_lock;
};

struct CallbackFileSystem : HookFileSystem {
  using AfterCallback = std::function<void()>;

  explicit CallbackFileSystem(AfterCallback&& p)
    : HookFileSystem{irs::Runtime::Get().Files()}, after(std::move(p)) {}

  void OnCreated(std::string_view) final { after(); }

  AfterCallback after;
};

typedef std::tuple<tests::DirParam> index_test_context;

// A posting list is written before anything is deleted, so a reader walking
// one sees documents the segment no longer has. Only a plan knows about the
// segment's mask, and a test that drives the postings directly builds none.
inline std::unique_ptr<PostingsCursor> MaskPostings(
  const irs::SegmentView& segment, irs::TermPostings::ptr&& postings,
  irs::IndexFeatures features = irs::IndexFeatures::None) {
  return std::make_unique<PostingsCursor>(std::move(postings), features,
                                          segment.Deleted());
}

inline std::unique_ptr<PostingsCursor> MaskPostings(
  const irs::SegmentView& segment, const irs::TermReader& field,
  const irs::PostingMeta& meta,
  irs::IndexFeatures features = irs::IndexFeatures::None,
  const irs::PostingPositions& positions = {}) {
  return MaskPostings(segment, PostingsOf(field, meta, features, positions),
                      features);
}

class IndexTestBase : public virtual TestParamBase<index_test_context> {
 public:
  static std::string to_string(
    const testing::TestParamInfo<index_test_context>& info);

 protected:
  std::shared_ptr<IndexDir> get_directory(const TestBase& ctx) const;

  IndexDir& dir() const { return *_dir; }
  const index_t& index() const { return _index; }
  index_t& index() { return _index; }

  uint32_t GetPostingsBlockSize() const;

  irs::SegmentSession open_writer(const IndexDir& dir,
                                  OpenMode mode = kOmCreate,
                                  const IndexOptions& options = {}) const {
    if (!(mode & kOmAppend)) {
      dir.Clear();
    }
    return dir.Session(options);
  }

  irs::SegmentSession open_writer(OpenMode mode = kOmCreate,
                                  const IndexOptions& options = {}) const {
    return open_writer(*_dir, mode, options);
  }

  tests::Reader open_reader() const { return _dir->Read(); }

  void assert_index(irs::IndexFeatures features, size_t skip = 0,
                    const irs::RegexpAcceptor* acceptor = nullptr) const {
    tests::AssertIndex(open_reader(), index(), features, skip, acceptor);
  }

  void SetUp() final {
    TestBase::SetUp();

    // set directory
    _dir = nullptr;
    _dir = get_directory(*this);
    ASSERT_NE(nullptr, _dir);
  }

  void TearDown() final {
    _dir = nullptr;
    TestBase::TearDown();
  }

  // Called inside the per-doc insert transaction. Tests use it to copy
  // selected source fields into cs columns keyed by a per-file
  // `constexpr irs::field_id` constant (see `tests::StoreFieldAt`).
  using StoreHook =
    std::function<void(irs::SegmentWriter::Batch&, const tests::Document&)>;

  void write_segment(irs::SegmentSession& writer, tests::IndexSegment& segment,
                     tests::DocGeneratorBase& gen, const StoreHook& store = {});

  void add_segment(irs::SegmentSession& writer, tests::DocGeneratorBase& gen,
                   const StoreHook& store = {});

  void add_segments(irs::SegmentSession& writer,
                    std::vector<DocGeneratorBase::ptr>& gens);

  void add_segment(tests::DocGeneratorBase& gen, OpenMode mode = kOmCreate,
                   const IndexOptions& opts = {}, const StoreHook& store = {});
  void add_segment_batched(tests::DocGeneratorBase& gen, size_t batch_size,
                           OpenMode mode = kOmCreate,
                           const IndexOptions& opts = {});

 private:
  index_t _index;
  std::shared_ptr<IndexDir> _dir;
};

}  // namespace tests
