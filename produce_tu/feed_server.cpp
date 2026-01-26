#include "produce_tu/feed_server.hpp"

#include "rdma_proto_utils.hpp" // jobparam_to_proto, taskunit_to_proto
#include "server.hpp"           // cache_jobparam_on_server, push_task_to_server_queue_proto

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <iostream>
#include <string>

#ifdef _WIN32
#include <direct.h> // _mkdir
#else
#include <sys/stat.h> // mkdir
#include <sys/types.h>
#endif

namespace produce_tu
{

    static bool is_sep(char c)
    {
#ifdef _WIN32
        return c == '/' || c == '\\';
#else
        return c == '/';
#endif
    }

    static int mkdir_one(const std::string &path)
    {
        if (path.empty())
        {
            return 0;
        }

#ifdef _WIN32
        return _mkdir(path.c_str());
#else
        return ::mkdir(path.c_str(), 0755);
#endif
    }

    static bool create_directories_best_effort(std::string path)
    {
        while (!path.empty() && is_sep(path.back()))
        {
            path.pop_back();
        }
        if (path.empty())
        {
            return false;
        }

        for (std::size_t i = 0; i < path.size(); ++i)
        {
            if (!is_sep(path[i]))
            {
                continue;
            }

            std::string sub = path.substr(0, i);
#ifdef _WIN32
            // Skip drive prefix like "C:"
            if (sub.size() == 2 && sub[1] == ':')
            {
                continue;
            }
#endif
            if (sub.empty())
            {
                continue;
            }

            if (mkdir_one(sub) != 0)
            {
                if (errno != EEXIST)
                {
                    return false;
                }
            }
        }

        if (mkdir_one(path) != 0)
        {
            if (errno != EEXIST)
            {
                return false;
            }
        }
        return true;
    }

    static std::string join_path(const std::string &dir, const char *name)
    {
        if (dir.empty())
        {
            return std::string(name);
        }
        if (dir.back() == '/' || dir.back() == '\\')
        {
            return dir + name;
        }
        return dir + "/" + name;
    }

    static void dump_jobs_best_effort(const std::string &dump_dir, const job_q &jobs_snapshot)
    {
        if (dump_dir.empty())
        {
            return;
        }

        (void)create_directories_best_effort(dump_dir);

        const std::string path = join_path(dump_dir, "job_dump.pbtxt");
        std::ofstream ofs(path.c_str(), std::ios::out | std::ios::trunc);
        if (!ofs.is_open())
        {
            std::cerr << "[dump] cannot open " << path << " for write: " << std::strerror(errno) << "\n";
            return;
        }

        ofs << "# job_dump (text)\n";
        ofs << "# jobs=" << jobs_snapshot.size() << "\n";

        std::queue<job_item> q = jobs_snapshot;
        std::size_t idx = 0;
        while (!q.empty())
        {
            const job_item &job = q.front();
            ofs << "job {\n";
            ofs << "  index: " << idx++ << "\n";
            ofs << "  job_id: " << job.param.job_id << "\n";
            ofs << "  sat_count: " << job.param.SatInfo.size() << "\n";
            ofs << "  jam_count: " << job.param.JamParam.size() << "\n";
            ofs << "  recv_id: " << job.param.RecvParam.RecvId << "\n";
            ofs << "  min_elev: " << job.param.RecvParam.MinElevation << "\n";
            ofs << "  terrian_flag: " << (job.param.EnvironParam.TerrianFlag ? 1 : 0) << "\n";
            ofs << "  terrian_path: \"" << job.param.EnvironParam.TerrianPath << "\"\n";
            ofs << "  point_count: " << job.recvsPos.size() << "\n";
            ofs << "  recvsPos: [\n";
            for (std::size_t i = 0; i < job.recvsPos.size(); ++i)
            {
                const SPosLLH &p = job.recvsPos[i];
                ofs << "    { Latitude: " << p.Latitude << ", Longitude: " << p.Longitude << ", Heigh: " << p.Heigh << " }\n";
            }
            ofs << "  ]\n";
            ofs << "}\n";
            q.pop();
        }

        ofs.flush();
        std::cerr << "[dump] wrote " << path << "\n";
    }

    void enqueue_jobs_to_server(job_q jobs, std::size_t chunk_len)
    {
        enqueue_jobs_to_server(std::move(jobs), chunk_len, std::string());
    }

    void enqueue_jobs_to_server(job_q jobs, std::size_t chunk_len, const std::string &dump_dir)
    {
        if (chunk_len == 0)
        {
            chunk_len = 1;
        }

        if (!dump_dir.empty())
        {
            dump_jobs_best_effort(dump_dir, jobs);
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
