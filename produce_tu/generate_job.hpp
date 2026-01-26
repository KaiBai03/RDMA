#pragma once

#include <cstddef>
#include <queue>
#include <vector>

#include "calc/Algorithm.h"

namespace produce_tu
{

    struct job_item
    {
        job_param param;
        std::vector<SPosLLH> recvsPos;
    };

    using job_q = std::queue<job_item>;

    // 随机生成 job 队列：
    // - job_count: 生成多少个 job
    // - points_per_job: 每个 job 生成多少个点位
    job_q generate_random_job_q(std::size_t job_count, std::size_t points_per_job);

} // namespace produce_tu
