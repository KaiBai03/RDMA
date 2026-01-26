// server.cpp
#include "common.hpp"
#include "server.hpp"
#include "rdma_buf_pool.hpp"
#include "rdma_utils.hpp"
#include "rdma_proto_utils.hpp"
#include "message.pb.h"

#include <queue>
#include <mutex>
#include <condition_variable>
#include <thread>
#include <iostream>
#include <vector>
#include <cstring>
#include <chrono>
#include <atomic>
#include <memory>
#include <unordered_map>
#include <unordered_set>
#include <cerrno>
#include <cstdlib>

using namespace std;

RDMA server;

// 运行控制标志
static std::atomic<bool> server_running{false};

// 服务端本地任务队列与结果队列（线程安全）
// 使用 protobuf 类型的 shared_ptr 队列
static std::queue<std::shared_ptr<rdma_proto::TaskUnit>> task_q;
static std::queue<std::shared_ptr<rdma_proto::ResultUnit>> result_q;
static std::mutex task_q_mutex;
static std::mutex result_q_mutex;
static std::condition_variable q_cv;

// 缓冲池
static RdmaBufPool server_recv_pool;
static RdmaBufPool server_send_pool;

// job_id -> jobparam（由外部写入）
static std::unordered_map<uint64_t, rdma_proto::JobParam> g_jobparam_map;
static std::mutex g_jobparam_mtx;

// 记录已对“当前连接”发送过 jobparam 的 job_id（单 client demo 足够）
static std::unordered_set<uint64_t> g_jobparam_sent;

void server_demo_reset_flags()
{
    g_jobparam_sent.clear();
}

// 帮助函数：使用 BufCtx 提交 recv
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
    sge.lkey = server_recv_pool.mr()->lkey;

    memset(&wr, 0, sizeof(wr));
    wr.wr_id = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(b));
    wr.sg_list = &sge;
    wr.num_sge = 1;

    return ibv_post_recv(id->qp, &wr, &bad_wr);
}

// 推入 TaskUnit
void push_task_to_server_queue_proto(const rdma_proto::TaskUnit &t)
{
    auto tu = std::make_shared<rdma_proto::TaskUnit>(t);
    {
        std::lock_guard<std::mutex> lk(task_q_mutex);
        task_q.push(tu);
    }
    q_cv.notify_one();
}

bool server_try_pop_result_unit(rdma_proto::ResultUnit &out)
{
    std::lock_guard<std::mutex> lk(result_q_mutex);
    if (result_q.empty())
    {
        return false;
    }
    out = *result_q.front();
    result_q.pop();
    return true;
}

std::size_t server_result_queue_size()
{
    std::lock_guard<std::mutex> lk(result_q_mutex);
    return result_q.size();
}

void cache_jobparam_on_server(const rdma_proto::JobParam &jp)
{
    std::lock_guard<std::mutex> lk(g_jobparam_mtx);
    g_jobparam_map[jp.job_id()] = jp;
}

// 发送JOB_PARAM
int server_send_jobparam(rdma_cm_id *id, const rdma_proto::JobParam &jp, bool force_signaled)
{
    if (!id || !id->qp)
    {
        std::cout << "[server_send_jobparam] invalid rdma_cm_id\n";
        return -1;
    }
    rdma_proto::Envelope env;
    env.set_type(rdma_proto::Envelope::JOB_PARAM);
    *env.mutable_job_param() = jp;
    int ret = send_envelope(id->qp, server_send_pool, env, force_signaled);
    if (ret != 0)
    {
        std::cout << "[server_send_jobparam] send_envelope failed: " << ret << std::endl;
    }
    return ret;
}

int server_send_no_task()
{
    if (!server.id || !server.id->qp)
    {
        std::cout << "[server_send_no_task] invalid server.id\n";
        return -1;
    }
    rdma_proto::JobParam jp;
    jp.set_job_id(0);
    int ret = server_send_jobparam(server.id, jp, false);
    if (ret == 0)
    {
        std::cout << "[server] sent NO_TASK(job_id=0)" << std::endl;
    }
    else
    {
        std::cout << "[server] send NO_TASK failed ret=" << ret << std::endl;
    }
    return ret;
}
int listen_on_ip_port(const char *ip, int port)
{
    server.ec = rdma_create_event_channel();
    if (!server.ec)
        return 1;

    int ret = rdma_create_id(server.ec, &server.listen_id, nullptr, RDMA_PS_TCP);
    if (ret)
        return 2;

    sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (ip && std::strcmp(ip, "0.0.0.0") != 0)
    {
        if (inet_pton(AF_INET, ip, &addr.sin_addr) != 1)
        {
            std::cout << "[server] inet_pton failed for ip=" << ip << " errno=" << errno << " (" << std::strerror(errno) << ")" << std::endl;
            return 3;
        }
    }
    else
    {
        addr.sin_addr.s_addr = INADDR_ANY;
    }

    ret = rdma_bind_addr(server.listen_id, (struct sockaddr *)&addr);
    if (ret)
    {
        std::cout << "[server] rdma_bind_addr failed ip=" << (ip ? ip : "0.0.0.0") << " port=" << port
                  << " ret=" << ret << " errno=" << errno << " (" << std::strerror(errno) << ")" << std::endl;
        return 3;
    }

    ret = rdma_listen(server.listen_id, 6);
    if (ret)
    {
        std::cout << "[server] rdma_listen failed port=" << port
                  << " ret=" << ret << " errno=" << errno << " (" << std::strerror(errno) << ")" << std::endl;
        return 4;
    }
    return 0;
}

int listen_on_port(int port)
{
    return listen_on_ip_port(nullptr, port);
}

// accept 客户端连接并创建 qp/mr/cq 等资源
int accept()
{
    rdma_cm_event *event = nullptr;
    int ret = rdma_get_cm_event(server.ec, &event);
    if (ret || !event)
        return 1;
    if (event->event != RDMA_CM_EVENT_CONNECT_REQUEST)
    {
        cout << "收到非连接请求的事件: " << rdma_event_str(event->event) << endl;
        rdma_ack_cm_event(event);
        return 1;
    }

    server.id = event->id;
    rdma_ack_cm_event(event);

    server.pd = ibv_alloc_pd(server.id->verbs);
    if (!server.pd)
        return 2;

    // 初始化池：recv pool & send pool（每个 pool 注册自己的 MR）
    if (server_recv_pool.init(server.pd, BUF_SIZE, PRE_POST_RECV, IBV_ACCESS_LOCAL_WRITE) != 0)
    {
        std::cout << "[server] init recv pool failed" << std::endl;
        return 3;
    }
    if (server_send_pool.init(server.pd, BUF_SIZE, SEND_POOL_SZ, IBV_ACCESS_LOCAL_WRITE) != 0)
    {
        std::cout << "[server] init send pool failed" << std::endl;
        return 3;
    }

    server.cq = ibv_create_cq(server.id->verbs, CQE, NULL, NULL, 0);
    if (!server.cq)
        return 4;

    ibv_qp_init_attr qp_init_attr;
    memset(&qp_init_attr, 0, sizeof(qp_init_attr));
    qp_init_attr.cap.max_send_wr = MAX_SEND_WR;
    qp_init_attr.cap.max_recv_wr = PRE_POST_RECV; // 增大接收能力
    qp_init_attr.cap.max_send_sge = 1;
    qp_init_attr.cap.max_recv_sge = 1;
    qp_init_attr.qp_context = &server;
    qp_init_attr.sq_sig_all = 0;
    qp_init_attr.qp_type = IBV_QPT_RC;
    qp_init_attr.send_cq = server.cq;
    qp_init_attr.recv_cq = server.cq;
    ret = rdma_create_qp(server.id, server.pd, &qp_init_attr);
    server.qp = server.id->qp;
    if (ret)
        return 5;

    // 预投递多个 recv
    for (int i = 0; i < PRE_POST_RECV; ++i)
    {
        BufCtx *b = server_recv_pool.alloc();
        if (!b)
        {
            std::cout << "[server] pre-post recv alloc failed at i=" << i << std::endl;
            return 6;
        }
        int r = post_recv_with_ctx(b, server.id);
        if (r)
        {
            std::cout << "[server] pre-post recv failed at i=" << i << " ret=" << r << std::endl;
            server_recv_pool.free(b);
            return 6;
        }
    }

    // 通过 private_data 把 server recv MR 信息发给 client（兼容旧行为）
    exchange_data data;
    data.rkey = server_recv_pool.mr()->rkey;
    data.raddr = reinterpret_cast<uint64_t>(server_recv_pool.mr()->addr);

    rdma_conn_param conn_param;
    memset(&conn_param, 0, sizeof(conn_param));
    conn_param.initiator_depth = 1;
    conn_param.retry_count = 10;
    conn_param.private_data = &data;
    conn_param.private_data_len = sizeof(data);
    ret = rdma_accept(server.id, &conn_param);
    if (ret)
        return 7;

    ret = rdma_get_cm_event(server.ec, &event);
    if (ret || !event)
        return 8;
    if (event->event != RDMA_CM_EVENT_ESTABLISHED)
    {
        cout << "未成功接收，事件：" << rdma_event_str(event->event) << endl;
        rdma_ack_cm_event(event);
        return 8;
    }
    rdma_ack_cm_event(event);

    // 新连接建立后，重置“已发送参数”集合（按连接维度）
    g_jobparam_sent.clear();

    return 0;
}

// 将 TaskUnit 通过 send_pool 发送（构造 Envelope 类型 TASK_UNIT）
int server_send_taskunit(rdma_cm_id *id, const rdma_proto::TaskUnit &task)
{
    rdma_proto::Envelope env;
    env.set_type(rdma_proto::Envelope::TASK_UNIT);
    *env.mutable_task_unit() = task;
    // 在由 id 表示的连接上发送（id->qp）
    return send_envelope(id->qp, server_send_pool, env, false);
}

// 轮询 CQ 接收客户端发送的消息并根据类型处理
string receive()
{
    static bool wc_debug_enabled = []()
    {
        const char *v = std::getenv("RDMA_WC_DEBUG");
        return (v && *v && !(v[0] == '0' && v[1] == '\0'));
    }();

    int num_entries = 1;
    ibv_wc wc;
    int ret;
    int timeout_counter = 0;
    const int max_timeout_count = 10000;

    while (server_running.load())
    {
        ret = ibv_poll_cq(server.cq, num_entries, &wc);
        if (ret < 0)
        {
            cout << "[server] ibv_poll_cq error: " << ret << endl;
            return string();
        }
        if (ret == 0)
        {
            this_thread::sleep_for(chrono::microseconds(500));
            timeout_counter++;
            if (timeout_counter > max_timeout_count)
                return string();
            continue;
        }

        if (wc_debug_enabled)
        {
            printf("[server WC] opcode=%d status=%d(%s) wr_id=%" PRIu64 " byte_len=%u\n",
                   wc.opcode, wc.status, wc_status_str(wc.status), (uint64_t)wc.wr_id, wc.byte_len);
        }

        if (wc.status != IBV_WC_SUCCESS)
        {
            cout << "[server] 完成状态非 SUCCESS: status=" << wc.status
                 << " (" << wc_status_str(wc.status) << ")"
                 << " opcode=" << wc.opcode << " wr_id=" << wc.wr_id
                 << " byte_len=" << wc.byte_len << endl;
            continue;
        }

        if (wc.opcode == IBV_WC_RECV)
        {
            BufCtx *b = reinterpret_cast<BufCtx *>(static_cast<uintptr_t>(wc.wr_id));
            rdma_proto::Envelope env;

            bool ok = parse_envelope_from_buf(b, wc.byte_len, env);
            if (!ok)
            {
                std::cout << "[server] parse_envelope_from_buf 解析失败\n";
                // 重新投递并继续
                int rr = post_recv_with_ctx(b, server.id);
                if (rr)
                    server_recv_pool.free(b);
                continue;
            }

            if (env.type() == rdma_proto::Envelope::JOB_PARAM)
            {
                // 将来自客户端的 JOB_PARAM 视为“请求任务”
                std::shared_ptr<rdma_proto::TaskUnit> tu = nullptr;
                {
                    std::lock_guard<std::mutex> lk(task_q_mutex);
                    if (!task_q.empty())
                    {
                        tu = task_q.front();
                        task_q.pop();
                    }
                }
                if (tu)
                {
                    const uint64_t jid = tu->job_id();

                    // ✅ 新增：首次下发该 job 的 task 前，先发送该 job 的 JobParam
                    if (!g_jobparam_sent.count(jid))
                    {
                        rdma_proto::JobParam jp;
                        bool has = false;
                        {
                            std::lock_guard<std::mutex> lk(g_jobparam_mtx);
                            auto it = g_jobparam_map.find(jid);
                            if (it != g_jobparam_map.end())
                            {
                                jp = it->second; // 拷贝出来，避免锁内发送
                                has = true;
                            }
                        }

                        if (has)
                        {
                            int pret = server_send_jobparam(server.id, jp, false);
                            if (pret == 0)
                            {
                                g_jobparam_sent.insert(jid);
                                std::cout << "[server] sent jobparam first for job=" << jid << std::endl;
                            }
                            else
                            {
                                std::cout << "[server] send jobparam failed job=" << jid << " ret=" << pret << std::endl;
                                // 失败策略：不插入 sent，下次仍会重发
                            }
                        }
                        else
                        {
                            std::cout << "[server] jobparam missing for job=" << jid << std::endl;
                            // 最少改动：仍然发 task，让 client 侧先缓存 pending_units_ 等待参数
                        }
                    }

                    // 将该任务发送回此客户端（server.id 对应此连接）
                    int sret = server_send_taskunit(server.id, *tu);
                    if (sret != 0)
                    {
                        std::cout << "[server] 发送 task_unit 失败: " << sret << std::endl;
                        // 如果发送失败，将任务重新放回队列
                        std::lock_guard<std::mutex> lk(task_q_mutex);
                        task_q.push(tu);
                    }
                    else
                    {
                        std::cout << "[server] 已发送 task_unit job=" << tu->job_id() << " unit=" << tu->unit_id() << std::endl;
                    }
                }
                else
                {
                    // 没有任务可发送：发送一个 JOB_PARAM(job_id=0) 表示 NO_TASK
                    server_send_no_task();
                }
            }
            else if (env.type() == rdma_proto::Envelope::RESULT_UNIT)
            {
                auto rptr = std::make_shared<rdma_proto::ResultUnit>(env.result_unit());
                {
                    std::lock_guard<std::mutex> lk(result_q_mutex);
                    result_q.push(rptr);
                }
                std::cout << "[server] 收到 result_unit job=" << rptr->job_id() << " unit=" << rptr->unit_id() << std::endl;
            }
            else if (env.type() == rdma_proto::Envelope::TASK_UNIT)
            {
                // 如果客户端误发 TASK_UNIT 给服务器，我们也接受并放入 task_q
                auto tptr = std::make_shared<rdma_proto::TaskUnit>(env.task_unit());
                {
                    std::lock_guard<std::mutex> lk(task_q_mutex);
                    task_q.push(tptr);
                }
                std::cout << "[server] 收到来自客户端的 task_unit job=" << tptr->job_id() << " unit=" << tptr->unit_id() << std::endl;
            }
            else
            {
                std::cout << "[server] 收到未知的 Envelope 类型: " << env.type() << std::endl;
            }

            // 重新投递该缓冲以便后续接收
            int r = post_recv_with_ctx(b, server.id);
            if (r)
            {
                std::cout << "[server] post_recv 失败: " << r << std::endl;
                server_recv_pool.free(b);
            }
        }
        else if (wc.opcode == IBV_WC_SEND)
        {
            // 发送完成，回收发送缓冲
            BufCtx *sctx = reinterpret_cast<BufCtx *>(static_cast<uintptr_t>(wc.wr_id));
            rdma_handle_send_completion(sctx, server_send_pool);
            continue;
        }
        else
        {
            cout << "[server] 忽略非 RECV 的完成事件: opcode=" << wc.opcode
                 << " wr_id=" << wc.wr_id << " byte_len=" << wc.byte_len << endl;
            continue;
        }
    }

    return string();
}

void server_run_loop()
{
    cout << "[server] 进入消息处理循环" << endl;
    server_running.store(true);

    while (server_running.load())
    {
        // 调用 receive()，其内部会处理请求并返回。
        string dummy = receive();
        if (!server_running.load())
            break;
    }

    cout << "[server] server_run_loop 退出" << endl;
}

void server_request_stop()
{
    server_running.store(false);
    // 可以追加逻辑以触发 CQ，使 receive 退出
}

// 清理资源
void server_cleanup_rdma()
{
    server_recv_pool.destroy();
    server_send_pool.destroy();

    if (server.id)
    {
        rdma_disconnect(server.id);
    }
    if (server.pd)
    {
        ibv_dealloc_pd(server.pd);
        server.pd = nullptr;
    }
    if (server.cq)
    {
        ibv_destroy_cq(server.cq);
        server.cq = nullptr;
    }
    if (server.id)
    {
        rdma_destroy_id(server.id);
        server.id = nullptr;
    }
    if (server.ec)
    {
        rdma_destroy_event_channel(server.ec);
        server.ec = nullptr;
    }
}