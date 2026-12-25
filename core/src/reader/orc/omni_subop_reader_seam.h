/*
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
/*
 * OmniSubOperator rlev2 micro-operator seam (nextBatch-skipPending).
 *
 * Compiled only when OMNI_SUBOP_ENABLED is defined (root CMake option);
 * without it this header expands to nothing and OmniRLEv2's native
 * "materialize whole run + copyDataFromBuffer" paths are byte-identical
 * to the baseline (macro-off products). Named "seam" rather than "hook"
 * because the Omni side is a compile-time macro with direct calls — there
 * is no runtime hook (that is the velox-side mechanism).
 */
#ifndef OMNI_SUBOP_READER_SEAM_H
#define OMNI_SUBOP_READER_SEAM_H

#ifdef OMNI_SUBOP_ENABLED

#include "adapters/omniruntime/Rlev2Batch.h"

#endif /* OMNI_SUBOP_ENABLED */
#endif /* OMNI_SUBOP_READER_SEAM_H */
