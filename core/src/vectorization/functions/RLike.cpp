/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2025-2025. All rights reserved.
 * Description: RLike function implementation
 */

#include "RLike.h"
#include <re2/re2.h>
#include <array>
#include <limits>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include "vectorization/RLikeFallback.h"

namespace {
std::shared_mutex fallbackMutex;
OmniRLikeCallback fallback = nullptr;
} // namespace

extern "C" void OmniSetRLikeFallback(OmniRLikeCallback callback)
{
    std::unique_lock lock(fallbackMutex);
    fallback = callback;
}

namespace omniruntime::vectorization {
using namespace omniruntime::type;
using namespace omniruntime::vec;

namespace {
// RE2 accepts Java class intersections but treats the ampersands as literals.
bool HasClassIntersection(std::string_view pattern)
{
    if (pattern.find("&&") == std::string_view::npos) {
        return false;
    }
    size_t depth = 0;
    for (size_t i = 0; i + 1 < pattern.size(); ++i) {
        if (pattern[i] == '\\') {
            if (pattern[++i] == 'Q') {
                i = pattern.find("\\E", i + 1);
                if (i == std::string_view::npos) {
                    return false;
                }
                ++i;
            }
        } else if (pattern[i] == '[') {
            ++depth;
            if (pattern[i + 1] == '^') {
                ++i;
            }
            // A leading ']' is a literal, including after the negation marker.
            if (i + 1 < pattern.size() && pattern[i + 1] == ']') {
                ++i;
            }
        } else if (depth && pattern[i] == ']') {
            --depth;
        } else if (depth && pattern[i] == '&' && pattern[i + 1] == '&') {
            return true;
        }
    }
    return false;
}

// Keep the callback alive through the last flush.
class FallbackBatch {
public:
    explicit FallbackBatch(Vector<bool>& output) : output_(output), lock_(fallbackMutex) {}

    bool TryAdd(int32_t row, std::string_view text, std::string_view pattern, const RE2& regex)
    {
        if (!fallback) {
            if (regex.ok()) {
                return false; // Java fallback disabled: retain the original RE2 behavior.
            }
            OMNI_THROW("RLike regex search Error: ", regex.error());
        }
        constexpr size_t maxBytes = std::numeric_limits<int32_t>::max();
        if (text.size() > maxBytes || pattern.size() > maxBytes - text.size()) {
            OMNI_THROW("RLike", "Row too large for Java regex matching");
        }
        if (count_ && data_.size() + text.size() + pattern.size() > 1024 * 1024) {
            Flush();
        }
        rows_[count_] = row;
        data_.append(text);
        ends_[2 * count_] = static_cast<int32_t>(data_.size());
        data_.append(pattern);
        ends_[2 * count_ + 1] = static_cast<int32_t>(data_.size());
        if (++count_ == BATCH_SIZE) {
            Flush();
        }
        return true;
    }

    void Flush()
    {
        if (count_ == 0) {
            return;
        }
        std::array<int8_t, BATCH_SIZE> matches;
        if (!fallback(data_.data(), static_cast<int32_t>(data_.size()), ends_.data(), count_, matches.data())) {
            OMNI_THROW("RLike", "Java regex callback failed");
        }
        for (int32_t i = 0; i < count_; ++i) {
            if (matches[i] == -1) {
                OMNI_THROW("RLike", "Java PatternSyntaxException at batch row {}", rows_[i]);
            }
            if (matches[i] != 0 && matches[i] != 1) {
                OMNI_THROW("RLike", "Invalid Java regex result");
            }
            output_.SetValue(rows_[i], matches[i] != 0);
        }
        count_ = 0;
        data_.clear();
    }

private:
    static constexpr int32_t BATCH_SIZE = 256;
    Vector<bool>& output_;
    std::shared_lock<std::shared_mutex> lock_;
    std::string data_;
    std::array<int32_t, BATCH_SIZE> rows_;
    std::array<int32_t, 2 * BATCH_SIZE> ends_;
    int32_t count_ = 0;
};
} // namespace

void RLikeFunction::Apply(std::stack<BaseVector*>& args, const DataTypePtr& outputType, BaseVector*& result,
                          ExecutionContext* context) const
{
    std::unique_ptr<BaseVector> patterns(args.top());
    args.pop();
    std::unique_ptr<BaseVector> strings(args.top());
    args.pop();

    const auto size = strings->GetSize();
    std::unique_ptr<BaseVector> output(VectorHelper::CreateFlatVector(outputType->GetId(), size));
    auto* values = static_cast<Vector<bool>*>(output.get());
    const bool constantPattern = patterns->GetEncoding() == OMNI_ENCODING_CONST;
    const bool constantText = strings->GetEncoding() == OMNI_ENCODING_CONST;
    std::unique_ptr<RE2> regex;
    bool needsJava = false;
    std::unique_ptr<FallbackBatch> pending;

    for (int32_t row = 0; row < size; ++row) {
        if (strings->IsNull(constantText ? 0 : row) || patterns->IsNull(constantPattern ? 0 : row)) {
            values->SetNull(row);
            continue;
        }
        auto pattern = GetStringValueFromVector(patterns.get(), row);
        if (pattern.empty()) {
            values->SetValue(row, true);
            continue;
        }
        auto text = GetStringValueFromVector(strings.get(), row);
        if (!regex || (!constantPattern && pattern != regex->pattern())) {
            regex = std::make_unique<RE2>(re2::StringPiece(pattern.data(), pattern.size()), RE2::Quiet);
            needsJava = !regex->ok() || HasClassIntersection(pattern);
        }
        if (needsJava) {
            if (!pending) {
                pending = std::make_unique<FallbackBatch>(*values);
            }
            if (pending->TryAdd(row, text, pattern, *regex)) {
                continue;
            }
        }
        values->SetValue(row, RE2::PartialMatch(re2::StringPiece(text.data(), text.size()), *regex));
    }
    if (pending) {
        pending->Flush();
    }
    result = output.release();
}

std::string_view RLikeFunction::GetStringValueFromVector(BaseVector* vec, int32_t row) const
{
    Encoding encoding = vec->GetEncoding();

    if (encoding == OMNI_ENCODING_CONST) {
        auto* constVec = static_cast<ConstVector<std::string_view>*>(vec);
        return constVec->GetConstValue();
    } else if (encoding == OMNI_FLAT) {
        auto* flatVec = static_cast<Vector<LargeStringContainer<std::string_view>>*>(vec);
        return flatVec->GetValue(row);
    } else if (encoding == OMNI_DICTIONARY) {
        auto* dictVec = static_cast<Vector<DictionaryContainer<std::string_view, LargeStringContainer>>*>(vec);
        return dictVec->GetValue(row);
    } else {
        OMNI_THROW("RLike function Error", "Unsupported encoding type for string");
    }
}
} // namespace omniruntime::vectorization
