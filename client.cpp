// client.cpp
#include "client.hpp"
#include "rdma_buf_pool.hpp"
#include "rdma_utils.hpp"
#include "rdma_proto_utils.hpp"
#include "message.pb.h"

#include "thread_pool.hpp"
#include "calc/dop_calc.hpp"

#include <queue>
#include <mutex>
#include <condition_variable>
#include <thread>
#include <vector>
#include <cstdint>
#include <algorithm>
#include <iostream>
#include <atomic>
#include <chrono>
#include <cstring>
#include <cerrno>
#include <cstdlib>
#include <memory>
#include <unordered_map>
#include <deque>

RDMA client;

// 运行控制标志
static std::atomic<bool> client_running{false};

// demo: server 返回 NO_TASK（JOB_PARAM 且 job_id==0）时置位，供 main 的 demo_client 自动退出
static std::atomic<bool> g_demo_no_task{false};

// 本地队列与同步原语（使用 protobuf 类型）
static std::queue<std::shared_ptr<rdma_proto::TaskUnit>> client_recv_q;
static std::mutex client_recv_mutex;
static std::condition_variable client_recv_cv;

static std::queue<std::shared_ptr<rdma_proto::ResultUnit>> client_result_q;
static std::mutex client_result_mutex;
static std::condition_variable client_result_cv;

// Pools
static RdmaBufPool client_recv_pool;
static RdmaBufPool client_send_pool;

// compute pool 与本地 JobParam / pending 单元管理
static std::unique_ptr<ThreadPool> compute_pool;
static size_t kComputeWorkers = std::max<size_t>(1, std::thread::hardware_concurrency() / 2);

// 本地保存收到的 JobParam（protobuf），以及 pending 的 TaskUnit 列表
static std::mutex job_param_mtx;
static std::unordered_map<size_t, rdma_proto::JobParam> job_params_;
static std::unordered_map<size_t, std::deque<std::shared_ptr<rdma_proto::TaskUnit>>> pending_units_;

// helper: 使用 ctx 提交 recv
static int post_recv_with_ctx(BufCtx *b, rdma_cm_id *id)
{
    if (!b || !id || !id->qp)
        return -1;
    ibv_sge sge;
    ibv_recv_wr wr;
    ibv_recv_wr *bad_wr = nullptr;

    memset(&sge, 0, sizeof(sge));
    sge.addr = reinterpret_cast<uintptr_t>(b->addr);
    sge.length = b->len;
    sge.lkey = client_recv_pool.mr()->lkey;

    memset(&wr, 0, sizeof(wr));
    wr.wr_id = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(b));
    wr.sg_list = &sge;
    wr.num_sge = 1;

    int ret = ibv_post_recv(id->qp, &wr, &bad_wr);
    return ret;
}

// 连接建立并初始化 RDMA 资源
int connect_to_ip_on_port(const char *ip, int port)
{
    client.ec = rdma_create_event_channel();
    if (!client.ec)
        return 1;

    int ret = rdma_create_id(client.ec, &client.id, nullptr, RDMA_PS_TCP);
    if (ret)
        return 2;

    sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, ip, &addr.sin_addr) != 1)
    {
        std::cout << "[client] inet_pton failed for ip=" << (ip ? ip : "(null)") << " errno=" << errno << std::endl;
        return 3;
    }
    ret = rdma_resolve_addr(client.id, nullptr, (sockaddr *)&addr, 2000);
    if (ret)
        return 3;

    rdma_cm_event *event = nullptr;
    ret = rdma_get_cm_event(client.ec, &event);
    if (ret != 0 || !event)
    {
        std::cout << "[client] rdma_get_cm_event(ADDR_RESOLVED) failed ret=" << ret << " errno=" << errno << std::endl;
        return 3;
    }
    if (event->event != RDMA_CM_EVENT_ADDR_RESOLVED)
    {
        std::cout << "地址解析未完成，事件: " << rdma_event_str(event->event) << std::endl;
        rdma_ack_cm_event(event);
        return 3;
    }
    rdma_ack_cm_event(event);

    ret = rdma_resolve_route(client.id, 2000);
    if (ret)
        return 4;

    ret = rdma_get_cm_event(client.ec, &event);
    if (ret != 0 || !event)
    {
        std::cout << "[client] rdma_get_cm_event(ROUTE_RESOLVED) failed ret=" << ret << " errno=" << errno << std::endl;
        return 4;
    }
    if (event->event != RDMA_CM_EVENT_ROUTE_RESOLVED)
    {
        std::cout << "路由解析未完成，事件: " << rdma_event_str(event->event) << std::endl;
        rdma_ack_cm_event(event);
        return 4;
    }
    rdma_ack_cm_event(event);

    client.pd = ibv_alloc_pd(client.id->verbs);
    if (!client.pd)
        return 5;

    // 初始化池：recv pool & send pool（每个 pool 会注册自己的 MR）
    if (client_recv_pool.init(client.pd, BUF_SIZE, PRE_POST_RECV, IBV_ACCESS_LOCAL_WRITE) != 0)
    {
        std::cout << "[client] init recv pool failed" << std::endl;
        return 6;
    }
    if (client_send_pool.init(client.pd, BUF_SIZE, SEND_POOL_SZ, IBV_ACCESS_LOCAL_WRITE) != 0)
    {
        std::cout << "[client] init send pool failed" << std::endl;
        return 6;
    }

    client.cq = ibv_create_cq(client.id->verbs, CQE, NULL, NULL, 0);
    if (!client.cq)
        return 7;

    ibv_qp_init_attr qp_init_attr;
    memset(&qp_init_attr, 0, sizeof(qp_init_attr));
    qp_init_attr.cap.max_send_wr = MAX_SEND_WR;
    qp_init_attr.cap.max_recv_wr = PRE_POST_RECV; // 增大接收能力
    qp_init_attr.cap.max_send_sge = 1;
    qp_init_attr.cap.max_recv_sge = 1;
    qp_init_attr.qp_context = &client;
    qp_init_attr.sq_sig_all = 0;
    qp_init_attr.qp_type = IBV_QPT_RC;
    qp_init_attr.send_cq = client.cq;
    qp_init_attr.recv_cq = client.cq;
    ret = rdma_create_qp(client.id, client.pd, &qp_init_attr);
    client.qp = client.id->qp;
    if (ret)
        return 8;

    // 连接建立前/后预投递多个 recv
    for (int i = 0; i < PRE_POST_RECV; ++i)
    {
        BufCtx *b = client_recv_pool.alloc();
        if (!b)
        {
            std::cout << "[client] pre-post recv alloc failed at i=" << i << std::endl;
            return 9;
        }
        int r = post_recv_with_ctx(b, client.id);
        if (r)
        {
            std::cout << "[client] pre-post recv failed at i=" << i << " ret=" << r << std::endl;
            client_recv_pool.free(b);
            return 9;
        }
    }

    // 将本端 recv MR 的 rkey/raddr 发给 server（保持原协议兼容）
    exchange_data data;
    data.rkey = client_recv_pool.mr()->rkey;
    data.raddr = reinterpret_cast<uint64_t>(client_recv_pool.mr()->addr);

    rdma_conn_param conn_param;
    memset(&conn_param, 0, sizeof(conn_param));
    conn_param.responder_resources = 1;
    conn_param.initiator_depth = 1;
    conn_param.retry_count = 3;
    conn_param.private_data = &data;
    conn_param.private_data_len = sizeof(data);
    ret = rdma_connect(client.id, &conn_param);
    if (ret)
        return 10;

    ret = rdma_get_cm_event(client.ec, &event);
    if (ret != 0 || !event)
    {
        std::cout << "[client] rdma_get_cm_event(ESTABLISHED) failed ret=" << ret << " errno=" << errno << std::endl;
        return 10;
    }
    if (event->event != RDMA_CM_EVENT_ESTABLISHED)
    {
        std::cout << "连接未建立，事件: " << rdma_event_str(event->event) << std::endl;
        rdma_ack_cm_event(event);
        return 10;
    }

    if (!event->param.conn.private_data || event->param.conn.private_data_len == 0)
    {
        std::cout << "服务端建链时未传输 rkey 和 raddr" << std::endl;
        rdma_ack_cm_event(event);
        return 6;
    }
    exchange_data remote_data;
    memcpy(&remote_data, event->param.conn.private_data, sizeof(exchange_data));
    client.rkey_on_remote = remote_data.rkey;
    client.raddr_on_remote = remote_data.raddr;

    rdma_ack_cm_event(event);

    // 初始化 compute pool (C++14 required for make_unique)
    compute_pool = std::make_unique<ThreadPool>(kComputeWorkers, 0);

    return 0;
}

// 发送请求任务或其它控制消息（示例：发送一个空 JobParam 作为 ready/request）
int client_send_task_request()
{
    rdma_proto::Envelope env;
    env.set_type(rdma_proto::Envelope::JOB_PARAM);
    rdma_proto::JobParam *jp = env.mutable_job_param();
    jp->set_job_id(0);

    int ret = send_envelope(client.qp, client_send_pool, env, true);
    if (ret != 0)
    {
        std::cout << "[client] 发送 TASK_REQUEST(JOB_PARAM) 失败: " << ret << std::endl;
    }
    else
    {
        std::cout << "[client] 已发送 TASK_REQUEST(JOB_PARAM)" << std::endl;
    }

    return ret;
}

bool client_demo_no_task_received()
{
    return g_demo_no_task.load();
}

void client_demo_reset_flags()
{
    g_demo_no_task.store(false);
}

// 将结果放入发送队列（统一由发送线程发送），避免直接同步发送导致 pool 耗尽
int client_send_result_unit(const rdma_proto::ResultUnit &ru)
{
    auto ru_ptr = std::make_shared<rdma_proto::ResultUnit>(ru);
    {
        std::lock_guard<std::mutex> lk(client_result_mutex);
        client_result_q.push(ru_ptr);
    }
    client_result_cv.notify_one();
    return 0;
}

/*
 * 接收线程：轮询 CQ，检测完成事件，并将 RECV 消息解析为 Envelope，按类型分发
 * 另处理 SEND completion，回收 send buffer
 */
void client_receive_loop()
{
    std::cout << "[client] receive loop started" << std::endl;
    static bool wc_debug_enabled = []()
    {
        const char *v = std::getenv("RDMA_WC_DEBUG");
        return (v && *v && !(v[0] == '0' && v[1] == '\0'));
    }();

    ibv_wc wc;
    while (client_running.load())
    {
        int ne = ibv_poll_cq(client.cq, 1, &wc);
        if (ne < 0)
        {
            std::cout << "[client] ibv_poll_cq error" << std::endl;
            break;
        }
        if (ne == 0)
        {
            std::this_thread::sleep_for(std::chrono::microseconds(200));
            continue;
        }

        if (wc_debug_enabled)
        {
            printf("[client WC] opcode=%d status=%d(%s) wr_id=%" PRIu64 " byte_len=%u\n",
                   wc.opcode, wc.status, wc_status_str(wc.status), (uint64_t)wc.wr_id, wc.byte_len);
        }

        if (wc.status != IBV_WC_SUCCESS)
        {
            std::cout << "[client] 完成状态错误: " << wc.status
                      << " (" << wc_status_str(wc.status) << ")"
                      << " opcode=" << wc.opcode << " wr_id=" << wc.wr_id << " byte_len=" << wc.byte_len << std::endl;
            continue;
        }

        if (wc.opcode == IBV_WC_RECV)
        {
            // wr_id 是 BufCtx*（来自 recv pool）
            BufCtx *b = reinterpret_cast<BufCtx *>(static_cast<uintptr_t>(wc.wr_id));
            rdma_proto::Envelope env;
            bool ok = parse_envelope_from_buf(b, wc.byte_len, env);
            if (!ok)
            {
                std::cout << "[client] 解析envelope错误\n";
            }
            else
            {
                if (env.type() == rdma_proto::Envelope::TASK_UNIT)
                {
                    auto tptr = std::make_shared<rdma_proto::TaskUnit>(env.task_unit());
                    {
                        std::lock_guard<std::mutex> lk(client_recv_mutex);
                        client_recv_q.push(tptr);
                    }
                    client_recv_cv.notify_one();
                    std::cout << "[client] 收到 task_unit job=" << tptr->job_id() << " unit=" << tptr->unit_id() << std::endl;
                }
                else if (env.type() == rdma_proto::Envelope::JOB_PARAM)
                {
                    // 收到 JobParam：保存到本地 job_params_，并回放 pending 单元
                    auto jp_proto = env.job_param();
                    size_t job_id = static_cast<size_t>(jp_proto.job_id());

                    // 约定：job_id==0 表示 server 当前无任务可下发（NO_TASK）
                    if (job_id == 0)
                    {
                        g_demo_no_task.store(true);
                        std::cout << "[client] 收到 NO_TASK(job_id=0)" << std::endl;
                        // 不写入 job_params_，也不回放 pending；由 main 的 demo_client 决定何时退出
                        // 继续保持接收线程运行，避免出现“接收线程退出但其他线程仍运行”的半退出状态。
                        goto client_recv_repost;
                    }

                    {
                        std::lock_guard<std::mutex> lk(job_param_mtx);
                        job_params_[job_id] = jp_proto;
                        auto it = pending_units_.find(job_id);
                        if (it != pending_units_.end())
                        {
                            std::lock_guard<std::mutex> lk2(client_recv_mutex);
                            for (auto &tptr : it->second)
                                client_recv_q.push(tptr);
                            pending_units_.erase(it);
                            client_recv_cv.notify_all();
                        }
                    }
                    std::cout << "[client] 已保存 JobParam job_id=" << job_id << std::endl;
                }
                else
                {
                    std::cout << "[client] 收到未知 Envelope type: " << env.type() << std::endl;
                }
            }

            // 重新 post_recv 使用同一缓冲
        client_recv_repost:
            int ret = post_recv_with_ctx(b, client.id);
            if (ret != 0)
            {
                std::cout << "[client] 重新 post_recv 失败: " << ret << std::endl;
                // 若失败将 ctx 归还（下次 pre-post 时再尝试）
                client_recv_pool.free(b);
            }
        }
        else if (wc.opcode == IBV_WC_SEND)
        {
            BufCtx *sctx = reinterpret_cast<BufCtx *>(static_cast<uintptr_t>(wc.wr_id));
            rdma_handle_send_completion(sctx, client_send_pool);
            continue;
        }
        else
        {
            std::cout << "[client] 完成事件（其他）: opcode=" << wc.opcode
                      << " wr_id=" << wc.wr_id << " byte_len=" << wc.byte_len << std::endl;
            continue;
        }
    }

    std::cout << "[client] receive loop exiting" << std::endl;
}

/*
 * 处理线程：从 client_recv_q 取 task_unit，使用本地 compute_pool 并直接调用 CalcDopAtPos,
 * 结果封装为 rdma_proto::ResultUnit 并放入 client_result_q，由 send 线程负责发送。
 */
void client_process_loop()
{
    std::cout << "[client] process loop (compute pool) started" << std::endl;

    while (client_running.load())
    {
        std::shared_ptr<rdma_proto::TaskUnit> tptr;
        {
            std::unique_lock<std::mutex> lk(client_recv_mutex);
            client_recv_cv.wait_for(lk, std::chrono::milliseconds(200), []()
                                    { return !client_recv_q.empty(); });
            if (!client_running.load())
                break;
            if (client_recv_q.empty())
                continue;
            tptr = client_recv_q.front();
            client_recv_q.pop();
        }

        if (!tptr)
            continue;

        const size_t job_id = static_cast<size_t>(tptr->job_id());
        rdma_proto::JobParam jp_proto;
        {
            std::lock_guard<std::mutex> lk(job_param_mtx);
            auto it = job_params_.find(job_id);
            if (it == job_params_.end())
            {
                // 没有参数，存入 pending_units_
                pending_units_[job_id].push_back(tptr);
                static const size_t kMaxPendingPerJob = 1024;
                if (pending_units_[job_id].size() > kMaxPendingPerJob)
                    pending_units_[job_id].pop_front();
                continue;
            }
            jp_proto = it->second; // copy
        }

        // 提交到 compute_pool 进行并行计算
        if (compute_pool)
        {
            compute_pool->submit([tptr, jp_proto]()
                                 {
                // 将 protobuf JobParam 转为中间类型 job_param（proto_to_jobparam 提供）
                job_param jp = proto_to_jobparam(jp_proto);

                // 构造本地 result_unit
                result_unit ru;
                ru.job_id = static_cast<size_t>(tptr->job_id());
                ru.unit_id = static_cast<size_t>(tptr->unit_id());
                ru.start_index = static_cast<uint64_t>(tptr->start_index());
                ru.calcResult.resize(tptr->recvspos_size());

                // 对每个位置调用 CalcDopAtPos
                for (int i = 0; i < tptr->recvspos_size(); ++i)
                {
                    SPosLLH pos;
                    pos.Latitude = tptr->recvspos(i).latitude();
                    pos.Longitude = tptr->recvspos(i).longitude();
                    pos.Heigh = tptr->recvspos(i).heigh();

                    CalcResult cr = CalcDopAtPos(pos, jp.SatInfo, jp.RecvParam, jp.JamParam, jp.EnvironParam);
                    ru.calcResult[i] = cr;
                }

                // 转为 protobuf 并入队发送
                rdma_proto::ResultUnit proto_ru = resultunit_to_proto(ru);
                auto proto_ptr = std::make_shared<rdma_proto::ResultUnit>(proto_ru);
                {
                    std::lock_guard<std::mutex> lk(client_result_mutex);
                    client_result_q.push(proto_ptr);
                }
                client_result_cv.notify_one(); });
        }
        else
        {
            std::cout << "[client] compute_pool 未初始化，无法处理 task_unit" << std::endl;
        }
    }

    std::cout << "[client] process loop (compute pool) exiting" << std::endl;
}

/*
 * 发送线程：当 client_result_q 非空时弹出元素并发送给 server（使用 protobuf Envelope）
 */
void client_send_results_loop()
{
    std::cout << "[client] send-results loop started" << std::endl;
    while (client_running.load())
    {
        std::unique_lock<std::mutex> lk(client_result_mutex);
        client_result_cv.wait_for(lk, std::chrono::milliseconds(200), []()
                                  { return !client_result_q.empty(); });
        if (!client_running.load())
            break;
        if (client_result_q.empty())
            continue;
        auto rptr = client_result_q.front();
        client_result_q.pop();
        lk.unlock();

        rdma_proto::Envelope env;
        env.set_type(rdma_proto::Envelope::RESULT_UNIT);
        *env.mutable_result_unit() = *rptr;

        int ret = send_envelope(client.qp, client_send_pool, env, false);
        if (ret != 0)
        {
            // 关键：不要丢结果，否则 server 永远等不到 expected_tasks。
            std::cout << "[client] 发送 result_unit 失败: " << ret << "（将重试）" << std::endl;
            {
                std::lock_guard<std::mutex> lk2(client_result_mutex);
                client_result_q.push(rptr);
            }
            client_result_cv.notify_one();
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
            continue;
        }

        std::cout << "[client] 已发送 result_unit job=" << rptr->job_id() << " unit=" << rptr->unit_id() << std::endl;

        // 发送下一个请求；若失败则重试（否则会卡住在 server 侧无结果）
        for (int attempt = 0; client_running.load() && attempt < 100; ++attempt)
        {
            int qret = client_send_task_request();
            if (qret == 0)
            {
                std::cout << "[client] 发送下一个任务请求" << std::endl;
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
    std::cout << "[client] send-results loop exiting" << std::endl;
}

/*
 * 启动三个线程的便捷函数（connect 成功后调用）
 * 返回线程对象列表，主线程应在退出之前 join 它们
 */
std::vector<std::thread> start_client_all_threads()
{
    client_running.store(true);
    std::vector<std::thread> threads;
    threads.emplace_back(client_receive_loop);
    threads.emplace_back(client_process_loop);
    threads.emplace_back(client_send_results_loop);
    return threads;
}

/*
 * 请求客户端内部循环停止；会通知条件变量并尽可能干净退出线程
 */
void client_request_stop()
{
    client_running.store(false);
    client_recv_cv.notify_all();
    client_result_cv.notify_all();

    // stop compute pool
    if (compute_pool)
    {
        compute_pool->stop();
        compute_pool.reset();
    }
}

/*
 * RDMA 资源清理
 */
void client_cleanup_rdma()
{
    if (client.id)
    {
        rdma_disconnect(client.id);
    }

    // 停止并释放 compute pool（若尚未 stop）
    if (compute_pool)
    {
        compute_pool->stop();
        compute_pool.reset();
    }

    client_recv_pool.destroy();
    client_send_pool.destroy();

    if (client.pd)
    {
        ibv_dealloc_pd(client.pd);
        client.pd = nullptr;
    }
    if (client.cq)
    {
        ibv_destroy_cq(client.cq);
        client.cq = nullptr;
    }
    if (client.id)
    {
        rdma_destroy_id(client.id);
        client.id = nullptr;
    }
    if (client.ec)
    {
        rdma_destroy_event_channel(client.ec);
        client.ec = nullptr;
    }
}