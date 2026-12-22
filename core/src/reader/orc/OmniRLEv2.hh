/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef OMNI_RLEV2_HH
#define OMNI_RLEV2_HH

#include <vector/vector_common.h>
#include "orc/RLEV2Util.hh"
#include "orc/RLEv2.hh"

#ifdef OMNI_SUBOP_ENABLED
/* OmniSubOperator rlev2 micro-operator seam: compiles to nothing when the
 * macro is off (baseline products unchanged). */
#include "omni_subop_reader_seam.h"
#endif

namespace omniruntime::reader {

std::unique_ptr<omniruntime::vec::BaseVector> makeFixedLengthVector(uint64_t numValues,
                                                                    omniruntime::type::DataTypeId dataTypeId);

std::unique_ptr<omniruntime::vec::BaseVector> makeDoubleVector(uint64_t numValues,
                                                               omniruntime::type::DataTypeId dataTypeId);

std::unique_ptr<omniruntime::vec::BaseVector> makeVarcharVector(uint64_t numValues,
                                                                omniruntime::type::DataTypeId dataTypeId);

std::unique_ptr<omniruntime::vec::BaseVector> makeDecimalVector(uint64_t numValues,
                                                                omniruntime::type::DataTypeId dataTypeId);

std::unique_ptr<omniruntime::vec::BaseVector> makeNewVector(uint64_t numValues, const ::orc::Type* baseTp,
                                                            omniruntime::type::DataTypeId dataTypeId);

class OmniRleDecoderV2 : public ::orc::RleDecoderV2 {
public:
    OmniRleDecoderV2(std::unique_ptr<::orc::SeekableInputStream> input, bool isSigned, ::orc::MemoryPool& pool)
        : ::orc::RleDecoderV2(std::move(input), isSigned, pool)
    {
    }
    /**
        * direct read VectorBatch in next
        * @param omnivec the BaseVector to push
        * @param numValues the numValues to push
        * @param nulls the nulls bits to push
        * @param baseTp the orcType to push
        * @param omniTypeId the int* of omniType to push
        */
    void next(omniruntime::vec::BaseVector* omnivec, uint64_t numValues, uint64_t* nulls, int omniTypeId);

    void next(int64_t* data, uint64_t numValues, uint64_t* nulls);

    void next(int32_t* data, uint64_t numValues, uint64_t* nulls);

    void next(int16_t* data, uint64_t numValues, uint64_t* nulls);

    void next(bool* data, uint64_t numValues, uint64_t* nulls);

    template <typename T>
    void next(T* data, uint64_t numValues, uint64_t* nulls);

    template <typename T>
    uint64_t nextShortRepeats(T* data, uint64_t offset, uint64_t numValues, uint64_t* nulls);

    template <typename T>
    uint64_t nextDirect(T* data, uint64_t offset, uint64_t numValues, uint64_t* nulls);

    template <typename T>
    uint64_t nextPatched(T* data, uint64_t offset, uint64_t numValues, uint64_t* nulls);

    template <typename T>
    uint64_t nextDelta(T* data, uint64_t offset, uint64_t numValues, uint64_t* nulls);

    template <typename T>
    uint64_t copyDataFromBuffer(T* data, uint64_t offset, uint64_t numValues, uint64_t* nulls);

    void readLongs(int64_t* data, uint64_t offset, uint64_t len, uint64_t fbs);

    void unrolledUnpack4(int64_t* data, uint64_t offset, uint64_t len);

    void unrolledUnpack8(int64_t* data, uint64_t offset, uint64_t len);

    void unrolledUnpack16(int64_t* data, uint64_t offset, uint64_t len);

    void unrolledUnpack24(int64_t* data, uint64_t offset, uint64_t len);

    void unrolledUnpack32(int64_t* data, uint64_t offset, uint64_t len);

    void unrolledUnpack40(int64_t* data, uint64_t offset, uint64_t len);

    void unrolledUnpack48(int64_t* data, uint64_t offset, uint64_t len);

    void unrolledUnpack56(int64_t* data, uint64_t offset, uint64_t len);

    void unrolledUnpack64(int64_t* data, uint64_t offset, uint64_t len);

    void plainUnpackLongs(int64_t* data, uint64_t offset, uint64_t len, uint64_t fbs);

#ifdef OMNI_SUBOP_ENABLED
    /* ---- OmniSubOperator rlev2 seam (nextBatch-skipPending) ---- */

    /* Encoding-aware skip override: replaces the base class
         * decode-and-discard with the shared kernel. */
    void skip(uint64_t numValues) override;

    /* Explicit seek override: calls the base class and then flags the
         * kernel state for re-initialization at the new row-group boundary.
         * This decouples the re-init trigger from the base class's internal
         * buffer management (the previous "both pointers null" heuristic
         * relied on the base seek implementation clearing them). */
    void seek(::orc::PositionProvider& location) override;

    /* Set by construction (first-use init) and by the seekToRowGroup
         * override above; cleared by subopEnsureInit. */
    bool omniSubOpSeeked_ = true;

    /* (Re)initializes the kernel state at a run boundary: on first use
         * and after every seek (both set omniSubOpSeeked_). */
    void subopEnsureInit();

    template <typename T>
    void subopNext(T* data, uint64_t numValues, uint64_t* nulls);

    /* Kernel state + output scratch, persistent across calls so the
         * stream stays sticky (run-boundary handoff only, design D4). */
    omni_subop::omniruntime_adapter::Rlev2SubOpState subopState_;
#endif
};
} // namespace omniruntime::reader

#endif
