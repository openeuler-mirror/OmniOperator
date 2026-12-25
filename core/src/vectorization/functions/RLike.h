/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2025-2025. All rights reserved.
 * Description: RLike function implementation
 */

#pragma once
#include <codecvt>
#include <string_view>
#include <vector>

#include "type/data_operations.h"
#include "util/debug.h"
#include "util/type_util.h"
#include "vector/array_vector.h"
#include "vector/vector_helper.h"
#include "vectorization/VectorFunction.h"

namespace omniruntime::vectorization {
using namespace omniruntime::type;
using namespace omniruntime::vec;
using namespace omniruntime::op;

class RLikeFunction : public VectorFunction {
public:
    explicit RLikeFunction() {}

    void Apply(std::stack<BaseVector*>& args, const DataTypePtr& outputType, BaseVector*& result,
               ExecutionContext* context) const override;

private:
    // Helper: Get string value from vector with different encodings
    std::string_view GetStringValueFromVector(BaseVector* vec, int32_t row) const;
};
} // namespace omniruntime::vectorization
