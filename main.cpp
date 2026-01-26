#include <iostream>
#include <string>
#include <cstring>
#include <cerrno>
#include <thread>
#include <chrono>
#include <fstream>
#include <vector>
#include <atomic>

#ifdef _WIN32
#include <direct.h> // _mkdir
#else
#include <sys/stat.h> // mkdir
#include <sys/types.h>
#endif
#include "common.hpp"
#include "server.hpp"
#include "client.hpp"

#include "produce_tu/feed_server.hpp"
#include "produce_tu/generate_job.hpp"

using namespace std;

void print_usage(const char *program_name)
{
    cout << "用法: " << program_name << " <mode> [ip] [port]" << endl;
    cout << "模式:" << endl;
    cout << "  client          - 运行客户端模式" << endl;
    cout << "  server          - 运行服务器模式" << endl;
    cout << "  demo_client     - 两进程demo：客户端自动跑到 NO_TASK 后退出" << endl;
    cout << "  demo_server     - 两进程demo：服务端自动跑到收齐结果后退出" << endl;
    cout << "参数:" << endl;
    cout << "  ip              - 指定IP地址 (可选)" << endl;
    cout << "  port            - 指定端口号 (可选)" << endl;
    cout << "  (demo_server 可额外指定 job_count points_per_job chunk_len [dump_dir])" << endl;
    cout << "示例:" << endl;
    cout << "  " << program_name << " client                    - 使用默认配置运行客户端" << endl;
    cout << "  " << program_name << " server                    - 使用默认配置运行服务器" << endl;
    cout << "  " << program_name << " demo_server               - demo服务端（自动退出）" << endl;
    cout << "  " << program_name << " demo_client               - demo客户端（自动退出）" << endl;
    cout << "  " << program_name << " client 192.168.100.223 52000 - 客户端连接到指定IP和端口" << endl;
    cout << "  " << program_name << " server 192.168.100.225 52000 - 服务器在指定IP和端口监听" << endl;
    cout << "  " << program_name << " demo_server 192.168.100.225 52000 10 1000 20 dumps - dump job/result 到目录" << endl;
}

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
        return 0;
#ifdef _WIN32
    return _mkdir(path.c_str());
#else
    return ::mkdir(path.c_str(), 0755);
#endif
}

static bool create_directories_best_effort(std::string path)
{
    while (!path.empty() && is_sep(path.back()))
        path.pop_back();
    if (path.empty())
        return false;

    for (std::size_t i = 0; i < path.size(); ++i)
    {
        if (!is_sep(path[i]))
            continue;

        std::string sub = path.substr(0, i);
#ifdef _WIN32
        if (sub.size() == 2 && sub[1] == ':')
            continue;
#endif
        if (sub.empty())
            continue;

        if (mkdir_one(sub) != 0)
        {
            if (errno != EEXIST)
                return false;
        }
    }

    if (mkdir_one(path) != 0)
    {
        if (errno != EEXIST)
            return false;
    }
    return true;
}

static std::string join_path(const std::string &dir, const char *name)
{
    if (dir.empty())
        return std::string(name);
    if (dir.back() == '/' || dir.back() == '\\')
        return dir + name;
    return dir + "/" + name;
}

static void dump_result_unit(std::ofstream &ofs, const rdma_proto::ResultUnit &ru)
{
    ofs << "result {\n";
    ofs << "  job_id: " << ru.job_id() << "\n";
    ofs << "  unit_id: " << ru.unit_id() << "\n";
    ofs << "  start_index: " << ru.start_index() << "\n";
    ofs << "  calcResult_count: " << ru.calcresult_size() << "\n";

    for (int i = 0; i < ru.calcresult_size(); ++i)
    {
        const rdma_proto::CalcResult &cr = ru.calcresult(i);
        ofs << "  calcResult {\n";
        ofs << "    VisDopValue: " << cr.visdopvalue() << "\n";
        ofs << "    AccessNum: " << cr.accessnum() << "\n";
        ofs << "    AvaDopValue: " << cr.avadopvalue() << "\n";
        ofs << "    AvailNum: " << cr.availnum() << "\n";
        ofs << "    PosAccuracy: " << cr.posaccuracy() << "\n";
        ofs << "    AvailValue: " << cr.availvalue() << "\n";
        ofs << "    FinalSigrate {\n";
        for (const auto &kv : cr.finalsigrate())
        {
            ofs << "      \"" << kv.first << "\": [";
            const rdma_proto::DoubleList &dl = kv.second;
            for (int j = 0; j < dl.values_size(); ++j)
            {
                if (j)
                    ofs << ", ";
                ofs << dl.values(j);
            }
            ofs << "]\n";
        }
        ofs << "    }\n";
        ofs << "  }\n";
    }

    ofs << "}\n";
}

static int run_demo_client(const char *ip = DEFAULT_SERVER_IP, int port = DEFAULT_PORT)
{
    cout << "启动 demo_client（自动退出）" << endl;
    cout << "目标服务器: " << ip << ":" << port << endl;

    int ret = connect_to_ip_on_port(ip, port);
    if (ret != 0)
    {
        cout << "连接建立失败，错误码: " << ret << endl;
        return ret;
    }
    cout << "连接建立成功" << endl;

    client_demo_reset_flags();
    vector<thread> client_threads = start_client_all_threads();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    (void)client_send_task_request();

    // 等待 server 返回 NO_TASK（JOB_PARAM job_id==0）
    auto start = std::chrono::steady_clock::now();
    while (!client_demo_no_task_received())
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - start).count();
        if (elapsed > 300)
        {
            cout << "[demo_client] 超时 300s 未收到 NO_TASK，准备退出（避免卡死）" << endl;
            break;
        }
    }

    client_request_stop();
    for (auto &t : client_threads)
    {
        if (t.joinable())
            t.join();
    }

    cout << "demo_client 已退出" << endl;
    return 0;
}

static int run_demo_server(const char *ip = DEFAULT_SERVER_IP, int port = DEFAULT_PORT,
                           std::size_t job_count = 10, std::size_t points_per_job = 1000, std::size_t chunk_len = 20,
                           const std::string &dump_dir = std::string())
{
    cout << "启动 demo_server（自动退出）" << endl;
    cout << "监听地址: " << (ip ? ip : "0.0.0.0") << ":" << port << endl;

    std::ofstream result_ofs;
    if (!dump_dir.empty())
    {
        (void)create_directories_best_effort(dump_dir);
        const std::string path = join_path(dump_dir, "result_dump.pbtxt");
        result_ofs.open(path.c_str(), std::ios::out | std::ios::trunc);
        if (!result_ofs.is_open())
        {
            cout << "[dump] 无法写入 " << path << "（继续运行，不影响demo）" << endl;
        }
        else
        {
            result_ofs << "# result_dump (text)\n";
            result_ofs.flush();
            cout << "[dump] result 将写入: " << path << endl;
        }
    }

    int ret = listen_on_ip_port(ip, port);
    if (ret != 0)
    {
        cout << "监听失败，错误码: " << ret << endl;
        return ret;
    }
    cout << "已开始监听客户端 CM 建链请求" << endl;

    ret = accept();
    if (ret != 0)
    {
        cout << "CM建链失败，错误码: " << ret << endl;
        return ret;
    }
    cout << "CM建链成功" << endl;

    // demo 标志位重置：避免上一次运行遗留状态
    server_demo_reset_flags();

    // 预生成 job，并切割为 task_unit 推入 server 侧队列
    {
        auto jobs = produce_tu::generate_random_job_q(job_count, points_per_job);
        produce_tu::enqueue_jobs_to_server(std::move(jobs), chunk_len, dump_dir);
        cout << "已预填任务: jobs=" << job_count << " points/job=" << points_per_job << " chunk_len=" << chunk_len << endl;
    }

    const std::size_t units_per_job = (chunk_len == 0) ? points_per_job : (points_per_job + chunk_len - 1) / chunk_len;
    const std::size_t expected_tasks = job_count * units_per_job;
    cout << "[demo_server] 预期 task/result 数量: " << expected_tasks << endl;

    std::thread svc_loop_thread(server_run_loop);

    // ===== 性能统计：初始化计时和监测 =====
    auto perf_t_start = std::chrono::steady_clock::now();
    std::atomic<bool> perf_first_request_received{false};
    std::atomic<std::uint64_t> perf_max_task_q_depth{0};
    std::atomic<std::uint64_t> perf_max_result_q_depth{0};

    // 观测线程：弹出 result_unit 并计数，达到 expected 后退出
    std::atomic<bool> watch_running{true};
    std::atomic<std::uint64_t> seen{0};
    std::thread result_watch_thread([&]()
                                    {
        while (watch_running.load())
        {
            rdma_proto::ResultUnit ru;
            bool got_any = false;
            while (server_try_pop_result_unit(ru))
            {
                got_any = true;
                auto now = ++seen;
                cout << "[demo_server] pop result job=" << ru.job_id() << " unit=" << ru.unit_id() << " (seen=" << now << "/" << expected_tasks << ")" << endl;

                if (result_ofs.is_open())
                {
                    dump_result_unit(result_ofs, ru);
                }
            }

            if (static_cast<std::size_t>(seen.load()) >= expected_tasks)
            {
                watch_running.store(false);
                break;
            }

            if (!got_any)
            {
                std::this_thread::sleep_for(std::chrono::milliseconds(200));
            }
        } });

    if (result_watch_thread.joinable())
        result_watch_thread.join();

    // ===== 性能统计：计算和输出结果 =====
    auto perf_t_end = std::chrono::steady_clock::now();
    double perf_elapsed_sec = std::chrono::duration<double>(perf_t_end - perf_t_start).count();
    double perf_throughput_per_sec = expected_tasks / perf_elapsed_sec;
    double perf_avg_job_time_ms = (perf_elapsed_sec * 1000.0) / job_count;

    cout << "\n========== 性能统计结果 ==========" << endl;
    cout << "[perf] 总耗时 (E2E): " << perf_elapsed_sec << " 秒" << endl;
    cout << "[perf] 吞吐量: " << perf_throughput_per_sec << " task_unit/秒" << endl;
    cout << "[perf] 平均每个job耗时: " << perf_avg_job_time_ms << " ms" << endl;
    cout << "[perf] 参数: job_count=" << job_count << " points_per_job=" << points_per_job << " chunk_len=" << chunk_len << endl;
    cout << "[perf] 实际处理: " << expected_tasks << " task_unit, " << job_count << " job, " << (job_count * points_per_job) << " points" << endl;
    cout << "=================================\n"
         << endl;

    // 关键：demo_server 不要在收齐结果后立刻停掉 server loop。
    // 否则 client 可能刚好发出了下一次 TASK_REQUEST，但 server 已退出，导致 client 看似“卡住无响应”。
    // 我们主动发一次 NO_TASK，给 client 一个明确的退出信号。
    server_send_no_task();

    // 给 NO_TASK 一个发送/接收窗口（保持 server loop 仍在运行）
    std::this_thread::sleep_for(std::chrono::milliseconds(500));

    // 请求 server 停止并 join
    server_request_stop();
    if (svc_loop_thread.joinable())
        svc_loop_thread.join();

    cout << "demo_server 已退出" << endl;
    return 0;
}

int run_client(const char *ip = DEFAULT_SERVER_IP, int port = DEFAULT_PORT)
{
    cout << "启动客户端模式" << endl;
    cout << "目标服务器: " << ip << ":" << port << endl;

    /**  在服务端开启监听后, 客户端再建立连接  **/
    int ret = connect_to_ip_on_port(ip, port);
    if (ret != 0)
    {
        cout << "连接建立失败，错误码: " << ret << endl;
        return ret;
    }
    cout << "连接建立成功" << endl;

    // 启动 recv/process/send 三条线程（返回线程对象以便 join）
    vector<thread> client_threads = start_client_all_threads();

    // 等待接收线程启动并稳定（短暂 sleep），避免时序性丢失消息
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    // 发起第一次请求
    (void)client_send_task_request();

    // 等待用户按回车以退出（此时我们要优雅停止线程）
    cout << "客户端：按回车退出程序并优雅关闭..." << endl;
    std::string dummy;
    std::getline(std::cin, dummy);

    // 请求线程退出并 join
    client_request_stop();
    for (auto &t : client_threads)
    {
        if (t.joinable())
            t.join();
    }

    // 可选释放 RDMA 资源
    // client_cleanup_rdma(); // 如果你想释放 RDMA 资源可以取消注释

    cout << "客户端已优雅退出" << endl;
    return 0;
}

int run_server(const char *ip = DEFAULT_SERVER_IP, int port = DEFAULT_PORT)
{
    cout << "启动服务器模式" << endl;
    cout << "监听地址: " << (ip ? ip : "0.0.0.0") << ":" << port << endl;

    /**  Server端开启监听  **/
    int ret = listen_on_ip_port(ip, port);
    if (ret != 0)
    {
        cout << "监听失败，错误码: " << ret << endl;
        return ret;
    }
    cout << "已开始监听客户端 CM 建链请求" << endl;

    /**  Server端accept连接请求  **/
    ret = accept();
    if (ret != 0)
    {
        cout << "CM建链失败，错误码: " << ret << endl;
        return ret;
    }
    cout << "CM建链成功" << endl;

    // 预生成一批 job，并切割为 task_unit 推入 server 侧队列
    {
        const std::size_t job_count = 10;
        const std::size_t points_per_job = 1000;
        const std::size_t chunk_len = 20;

        auto jobs = produce_tu::generate_random_job_q(job_count, points_per_job);
        produce_tu::enqueue_jobs_to_server(std::move(jobs), chunk_len);
        cout << "已预填任务: jobs=" << job_count << " points/job=" << points_per_job << " chunk_len=" << chunk_len << endl;
    }

    // 在独立线程运行 server_run_loop，这样 main 可在按回车后请求停止并 join
    std::thread svc_loop_thread(server_run_loop);

    // 结果观测线程：把 server result_q 中的结果弹出并打印
    std::atomic<bool> watch_running{true};
    std::thread result_watch_thread([&]()
                                    {
        std::uint64_t seen = 0;
        while (watch_running.load())
        {
            rdma_proto::ResultUnit ru;
            bool got_any = false;
            while (server_try_pop_result_unit(ru))
            {
                got_any = true;
                ++seen;
                cout << "[server-test] pop result job=" << ru.job_id() << " unit=" << ru.unit_id() << " (seen=" << seen << ")" << endl;
            }

            if (!got_any)
            {
                std::this_thread::sleep_for(std::chrono::milliseconds(200));
            }
        } });

    cout << "服务器：按回车退出程序并优雅关闭..." << endl;
    std::string dummy;
    std::getline(std::cin, dummy);

    watch_running.store(false);
    if (result_watch_thread.joinable())
        result_watch_thread.join();

    // 请求 server 停止并 join
    server_request_stop();
    if (svc_loop_thread.joinable())
        svc_loop_thread.join();

    // 可选释放 RDMA 资源
    // server_cleanup_rdma();

    cout << "服务器已优雅退出" << endl;
    return 0;
}

int main(int argc, char *argv[])
{
    // 检查参数数量
    if (argc < 2)
    {
        print_usage(argv[0]);
        return 1;
    }

    // 解析模式
    string mode = argv[1];

    // 解析IP和端口参数
    const char *ip = nullptr;
    int port = 0;

    if (argc >= 3)
    {
        ip = argv[2];
    }

    if (argc >= 4)
    {
        try
        {
            port = std::stoi(argv[3]);
            if (port <= 0 || port > 65535)
            {
                cout << "错误: 端口号必须在1-65535范围内" << endl;
                return 1;
            }
        }
        catch (const exception &e)
        {
            cout << "错误: 无效的端口号 '" << argv[3] << "'" << endl;
            return 1;
        }
    }

    // 根据模式运行相应的功能
    if (mode == "client")
    {
        if (ip == nullptr)
        {
            ip = DEFAULT_SERVER_IP;
        }
        if (port == 0)
        {
            port = DEFAULT_PORT;
        }
        return run_client(ip, port);
    }
    else if (mode == "server")
    {
        if (ip == nullptr)
        {
            ip = DEFAULT_SERVER_IP;
        }
        if (port == 0)
        {
            port = DEFAULT_PORT;
        }
        return run_server(ip, port);
    }
    else if (mode == "demo_client")
    {
        if (ip == nullptr)
        {
            ip = DEFAULT_SERVER_IP;
        }
        if (port == 0)
        {
            port = DEFAULT_PORT;
        }
        return run_demo_client(ip, port);
    }
    else if (mode == "demo_server")
    {
        if (ip == nullptr)
        {
            ip = DEFAULT_SERVER_IP;
        }
        if (port == 0)
        {
            port = DEFAULT_PORT;
        }

        // demo_server 可额外带 3 个数字参数：job_count points_per_job chunk_len
        // 以及可选 dump_dir：用于 dump job/result
        std::size_t job_count = 10;
        std::size_t points_per_job = 1000;
        std::size_t chunk_len = 20;
        std::string dump_dir;

        if (argc >= 5)
        {
            try
            {
                job_count = static_cast<std::size_t>(stoull(argv[4]));
            }
            catch (...)
            {
                cout << "错误: 无效的 job_count '" << argv[4] << "'" << endl;
                return 1;
            }
        }
        if (argc >= 6)
        {
            try
            {
                points_per_job = static_cast<std::size_t>(stoull(argv[5]));
            }
            catch (...)
            {
                cout << "错误: 无效的 points_per_job '" << argv[5] << "'" << endl;
                return 1;
            }
        }
        if (argc >= 7)
        {
            try
            {
                chunk_len = static_cast<std::size_t>(stoull(argv[6]));
            }
            catch (...)
            {
                cout << "错误: 无效的 chunk_len '" << argv[6] << "'" << endl;
                return 1;
            }
        }

        if (argc >= 8)
        {
            dump_dir = argv[7];
        }

        if (job_count == 0 || points_per_job == 0)
        {
            cout << "错误: job_count 和 points_per_job 必须 > 0" << endl;
            return 1;
        }

        return run_demo_server(ip, port, job_count, points_per_job, chunk_len, dump_dir);
    }
    else
    {
        cout << "错误: 未知模式 '" << mode << "'" << endl;
        print_usage(argv[0]);
        return 1;
    }

    return 0;
}