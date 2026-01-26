#pragma once

#include "Algorithm.h"

// 计算单个位置点的 DOP/可用性（简化版）。
CalcResult CalcDopAtPos(const SPosLLH &posLLH,
                        const SSatInfoParamMap &SatInfo,
                        const SRecvParam &RecvParam,
                        const SJamParamMap &JamParam,
                        const SEnvironParam &EnvironParam);
