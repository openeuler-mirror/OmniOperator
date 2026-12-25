/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026-2026. All rights reserved.
 * Description: Optional batch matcher for patterns rejected by RE2.
 */
#pragma once

#include <cstdint>

// Each row contributes UTF-8 text followed by its pattern. ends holds two exclusive
// byte offsets per row. Results are 0/1, or -1 at the first invalid Java pattern.
// The caller owns all buffers. Return false on bridge failure.
using OmniRLikeCallback = bool (*)(const char* data, int32_t bytes, const int32_t* ends, int32_t rows, int8_t* results);

// Passing nullptr waits for in-flight matches before unregistering.
extern "C" void OmniSetRLikeFallback(OmniRLikeCallback callback);
