#include "produce_tu/feed_server.hpp"

#include "rdma_proto_utils.hpp" // jobparam_to_proto, taskunit_to_proto
#include "server.hpp"           // cache_jobparam_on_server, push_task_to_server_queue_proto

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <string>

namespace produce_tu
{
    void enqueue_jobs_to_server(job_q jobs, std::size_t chunk_len, const std::string &dump_dir)
    {
        if (chunk_len == 0)
        {
            chunk_len = 1;
        }
        while (!jobs.empty())
        {
            job_item job = std::move(jobs.front());
            jobs.pop();

            // 1) 写入 job_id -> JobParam 缓存（供 server 首次下发该 job task 前先发参数）
            cache_jobparam_on_server(jobparam_to_proto(job.param));

            // 2) 切割 recvsPos -> task_unit 并推入 server 侧 task_q
            const std::size_t n = job.recvsPos.size();
            std::size_t unit_id = 0;

            for (std::size_t i = 0; i < n; i += chunk_len)
            {
                const std::size_t end = std::min(i + chunk_len, n);

                task_unit tu;
                tu.job_id_ = job.param.job_id;
                tu.unit_id_ = unit_id++;
                tu.start_index = static_cast<std::uint64_t>(i);
                tu.unit_size = end - i;

                tu.recvsPos_.assign(job.recvsPos.begin() + static_cast<std::ptrdiff_t>(i),
                                    job.recvsPos.begin() + static_cast<std::ptrdiff_t>(end));

                push_task_to_server_queue_proto(taskunit_to_proto(tu));
            }
        }
    }

}
