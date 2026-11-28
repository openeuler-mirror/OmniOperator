/*
 * OmniSubOperator rlev2 micro-operator seam (nextBatch-skipPending).
 *
 * Compiled only when OMNI_SUBOP_ENABLED is defined (root CMake option);
 * without it this header expands to nothing and OmniRLEv2's native
 * "materialize whole run + copyDataFromBuffer" paths are byte-identical
 * to the baseline (macro-off products). Named "seam" rather than "hook"
 * because the Omni side is a compile-time macro with direct calls — there
 * is no runtime hook (that is the velox-side mechanism).
 *
 * SPDX-License-Identifier: Apache-2.0
 */
#ifndef OMNI_SUBOP_READER_SEAM_H
#define OMNI_SUBOP_READER_SEAM_H

#ifdef OMNI_SUBOP_ENABLED

#include "adapters/omniruntime/Rlev2Batch.h"

namespace omniruntime::reader {

/* Returns true when the engine-side window pointers indicate a fresh
 * decoder or a seek (both leave them null): the kernel state must be
 * (re)initialized at the resulting run boundary. */
inline bool omniSubOpNeedsInit(const void* bufferStart, const void* bufferEnd) {
    return bufferStart == nullptr && bufferEnd == nullptr;
}

} // namespace omniruntime::reader

#endif /* OMNI_SUBOP_ENABLED */
#endif /* OMNI_SUBOP_READER_SEAM_H */
