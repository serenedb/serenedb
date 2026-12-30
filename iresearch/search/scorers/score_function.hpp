////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2022 ArangoDB GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
///
/// @author Andrey Abramov
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <limits>
#include <memory>

#include "iresearch/utils/basic_types.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/noncopyable.hpp"
#include "iresearch/utils/meta/type_limits.hpp"

namespace irs {

using scores_size_t = uint32_t;  // NOLINT
inline constexpr scores_size_t kScoreBlock = 32;
static_assert(kScoreBlock < std::numeric_limits<scores_size_t>::max());
using ScoreMask = uint32_t;
static_assert(kScoreBlock <= std::numeric_limits<ScoreMask>::digits);
inline constexpr scores_size_t kPostingBlock = doc_limits::kBlockSize;
static_assert(kPostingBlock < std::numeric_limits<scores_size_t>::max());
static_assert(kPostingBlock % kScoreBlock == 0);

struct PostingBits {
  const byte_type* words = nullptr;
  uint32_t count = 0;
  doc_id_t origin = 0;
};

enum class ScoreMergeType {
  Noop = 0,

  Sum,

  Max,
};

using MergeAxis =
  ArrayAxis<std::array{ScoreMergeType::Max, ScoreMergeType::Sum}>;

template<>
struct AxisFor<ScoreMergeType> {
  using Type = MergeAxis;
};

struct ScoreOperator {
  virtual ~ScoreOperator() = default;

  virtual score_t Score() const noexcept {
    score_t result;
    Score(&result, 1);
    return result;
  }

  virtual void Score(score_t* res, scores_size_t n) const noexcept = 0;
  virtual void ScoreSum(score_t* res, scores_size_t n) const noexcept = 0;
  virtual void ScoreMax(score_t* res, scores_size_t n) const noexcept = 0;

  virtual void ScoreBlock(score_t* res) const noexcept {
    Score(res, kScoreBlock);
  }
  virtual void ScoreSumBlock(score_t* res) const noexcept {
    ScoreSum(res, kScoreBlock);
  }
  virtual void ScoreMaxBlock(score_t* res) const noexcept {
    ScoreMax(res, kScoreBlock);
  }

  virtual void ScorePostingBlock(score_t* res) const noexcept {
    SDB_ASSERT(false);
  }
};

template<typename Derived, bool PostingBlock = true>
struct ScoreOperatorOf : ScoreOperator {
  score_t Score() const noexcept final {
    if constexpr (requires(const Derived& self) { self.ScoreOne(); }) {
      return Self().ScoreOne();
    } else {
      score_t res{};
      Self().ScoreImpl(&res, 1);
      return res;
    }
  }

  void Score(score_t* res, scores_size_t n) const noexcept final {
    Self().ScoreImpl(res, n);
  }
  void ScoreSum(score_t* res, scores_size_t n) const noexcept final {
    Self().template ScoreImpl<ScoreMergeType::Sum>(res, n);
  }
  void ScoreMax(score_t* res, scores_size_t n) const noexcept final {
    Self().template ScoreImpl<ScoreMergeType::Max>(res, n);
  }

  void ScoreBlock(score_t* res) const noexcept final {
    ScoreBlockOf<ScoreMergeType::Noop>(res);
  }
  void ScoreSumBlock(score_t* res) const noexcept final {
    ScoreBlockOf<ScoreMergeType::Sum>(res);
  }
  void ScoreMaxBlock(score_t* res) const noexcept final {
    ScoreBlockOf<ScoreMergeType::Max>(res);
  }

  void ScorePostingBlock(score_t* res) const noexcept final {
    if constexpr (PostingBlock) {
      Self().ScoreImpl(res, kPostingBlock);
    } else {
      ScoreOperator::ScorePostingBlock(res);
    }
  }

 private:
  template<ScoreMergeType M>
  IRS_FORCE_INLINE void ScoreBlockOf(score_t* res) const noexcept {
    if constexpr (requires(const Derived& self, score_t* out) {
                    self.template ScoreBlockImpl<M>(out);
                  }) {
      Self().template ScoreBlockImpl<M>(res);
    } else {
      Self().template ScoreImpl<M>(res, kScoreBlock);
    }
  }

  const Derived& Self() const noexcept {
    return static_cast<const Derived&>(*this);
  }
};

struct DefaultScore final : public ScoreOperator {
  score_t Score() const noexcept final { return 0; }

  void Score(score_t* res, scores_size_t n) const noexcept final;
  void ScoreSum(score_t* res, scores_size_t n) const noexcept final;
  void ScoreMax(score_t* res, scores_size_t n) const noexcept final;

  void ScoreBlock(score_t* res) const noexcept final;
  void ScoreSumBlock(score_t* res) const noexcept final;
  void ScoreMaxBlock(score_t* res) const noexcept final;

  void ScorePostingBlock(score_t* res) const noexcept final;
};

class ScoreFunction {
  inline static constinit DefaultScore gDefaultScore;

 public:
  template<typename T, typename... Args>
  static ScoreFunction Make(Args&&... args) {
    return ScoreFunction{std::make_unique<T>(std::forward<Args>(args)...)};
  }
  static ScoreFunction Default() noexcept { return ScoreFunction{}; }
  static ScoreFunction Constant(score_t value) noexcept;

  ScoreFunction() noexcept = default;
  ScoreFunction(ScoreFunction&& other) noexcept : ScoreFunction{} {
    std::swap(_impl, other._impl);
  }
  ScoreFunction& operator=(ScoreFunction&& other) noexcept {
    if (this != &other) {
      std::swap(_impl, other._impl);
    }
    return *this;
  }

  bool IsDefault() const noexcept { return _impl.get() == &gDefaultScore; }

  IRS_FORCE_INLINE score_t Score() const noexcept { return _impl->Score(); }

  template<ScoreMergeType MergeType = ScoreMergeType::Noop>
  IRS_FORCE_INLINE void Score(score_t* res, scores_size_t n) const noexcept {
    if constexpr (MergeType == ScoreMergeType::Sum) {
      _impl->ScoreSum(res, n);
    } else if constexpr (MergeType == ScoreMergeType::Max) {
      _impl->ScoreMax(res, n);
    } else {
      _impl->Score(res, n);
    }
  }

  template<ScoreMergeType MergeType = ScoreMergeType::Noop>
  IRS_FORCE_INLINE void ScoreBlock(score_t* res) const noexcept {
    if constexpr (MergeType == ScoreMergeType::Sum) {
      _impl->ScoreSumBlock(res);
    } else if constexpr (MergeType == ScoreMergeType::Max) {
      _impl->ScoreMaxBlock(res);
    } else {
      _impl->ScoreBlock(res);
    }
  }

  IRS_FORCE_INLINE void ScorePostingBlock(score_t* res) const noexcept {
    _impl->ScorePostingBlock(res);
  }

  bool operator==(const ScoreFunction& rhs) const noexcept = default;

 private:
  // TODO(codeworse) Allocate the operators in the arena of the query: then
  // `_impl` is a plain pointer, and this goes away.
  struct Deleter {
    void operator()(ScoreOperator* impl) const noexcept {
      if (impl != &gDefaultScore) {
        delete impl;
      }
    }
  };

  explicit ScoreFunction(std::unique_ptr<ScoreOperator> impl) noexcept
    : _impl{impl.release()} {
    SDB_ASSERT(_impl);
  }

  std::unique_ptr<ScoreOperator, Deleter> _impl{&gDefaultScore};
};

}  // namespace irs
