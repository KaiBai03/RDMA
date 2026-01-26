#pragma once

#include <cstddef>
#include <string>

#include "produce_tu/generate_job.hpp"

namespace produce_tu
{

    // 将 job 队列切割为 task_unit 并推入 server 侧队列，同时写入 job_id->JobParam 缓存。
    // - jobs: 生成的 job 队列（按值传入，内部会 move 消费）
    // - chunk_len: 每个 task_unit 包含的点位数量
    void enqueue_jobs_to_server(job_q jobs, std::size_t chunk_len);

    // 可选：将生成的 job dump 到 dump_dir/job_dump.pbtxt（文本）
    // - dump_dir 为空字符串时等价于不 dump
    void enqueue_jobs_to_server(job_q jobs, std::size_t chunk_len, const std::string &dump_dir);

} // namespace produce_tu
