#define _POSIX_C_SOURCE 200809L
#include "observer.h"
#include "wfg.h"

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static ThreadSlot   g_slots[MAX_THREADS];
static atomic_int   g_res_owner[MAX_RESOURCES];
static int          g_num_threads = 0;
static int          g_num_resources = 0;
static int          g_poll_ms = 20;

static pthread_t    g_monitor_tid;
static atomic_bool  g_running = false;
static pthread_mutex_t g_report_mtx = PTHREAD_MUTEX_INITIALIZER;
static FaultReport  g_latest_report;

static FILE *g_fp_events = NULL;
static FILE *g_fp_wfg    = NULL;
static FILE *g_fp_csv    = NULL;
static bool  g_first_wfg_entry = true;

uint64_t obs_now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static const char *event_name(uint32_t type) {
    switch (type) {
        case EV_LOCK_REQ:     return "LOCK_REQ";
        case EV_LOCK_ACQ:     return "LOCK_ACQ";
        case EV_LOCK_REL:     return "LOCK_REL";
        case EV_TRYLOCK_FAIL: return "TRYLOCK_FAIL";
        case EV_PROGRESS:     return "PROGRESS";
        default:              return "UNKNOWN";
    }
}

/* Lock-free SPSC push: chi duy nhat worker thread tid goi */
static inline void push_event(int tid, EventType type, int res_id, uint64_t ts) {
    if (tid < 0 || tid >= g_num_threads) return;
    ThreadSlot *s = &g_slots[tid];

    size_t head = atomic_load_explicit(&s->head, memory_order_relaxed);
    size_t next = (head + 1) & RING_MASK;
    size_t tail = atomic_load_explicit(&s->tail, memory_order_acquire);

    if (next == tail) {
        atomic_fetch_add_explicit(&s->dropped_events, 1, memory_order_relaxed);
        return;
    }

    ObsEvent *ev = &s->ring[head];
    ev->ts_ns  = ts;
    ev->tid    = tid;
    ev->res_id = res_id;
    ev->type   = (uint32_t)type;
    ev->seq    = ++s->local_seq;

    atomic_store_explicit(&s->head, next, memory_order_release);
}

void obs_register_thread(int tid) {
    if (tid < 0 || tid >= g_num_threads) return;
    atomic_store_explicit(&g_slots[tid].waiting_res, -1, memory_order_relaxed);
    atomic_store_explicit(&g_slots[tid].active, true, memory_order_release);
}

void obs_unregister_thread(int tid) {
    if (tid < 0 || tid >= g_num_threads) return;
    atomic_store_explicit(&g_slots[tid].waiting_res, -1, memory_order_relaxed);
    atomic_store_explicit(&g_slots[tid].active, false, memory_order_release);
}

void obs_on_lock_req(int tid, int res_id) {
    if (tid < 0 || tid >= g_num_threads) return;
    uint64_t now = obs_now_ns();
    atomic_store_explicit(&g_slots[tid].wait_start_ns, now, memory_order_relaxed);
    atomic_store_explicit(&g_slots[tid].waiting_res, res_id, memory_order_release);
    push_event(tid, EV_LOCK_REQ, res_id, now);
}

void obs_on_lock_acq(int tid, int res_id) {
    if (tid < 0 || tid >= g_num_threads || res_id < 0 || res_id >= g_num_resources) return;
    uint64_t now = obs_now_ns();
    uint64_t ws  = atomic_load_explicit(&g_slots[tid].wait_start_ns, memory_order_relaxed);
    if (ws > 0 && now >= ws) {
        atomic_fetch_add_explicit(&g_slots[tid].total_wait_ns, now - ws, memory_order_relaxed);
    }
    atomic_store_explicit(&g_slots[tid].waiting_res, -1, memory_order_release);
    atomic_store_explicit(&g_slots[tid].hold_start_ns, now, memory_order_relaxed);
    atomic_store_explicit(&g_res_owner[res_id], tid, memory_order_release);
    atomic_fetch_add_explicit(&g_slots[tid].lock_acq_count, 1, memory_order_relaxed);
    push_event(tid, EV_LOCK_ACQ, res_id, now);
}

void obs_on_lock_rel(int tid, int res_id) {
    if (tid < 0 || tid >= g_num_threads || res_id < 0 || res_id >= g_num_resources) return;
    uint64_t now = obs_now_ns();
    uint64_t hs  = atomic_load_explicit(&g_slots[tid].hold_start_ns, memory_order_relaxed);
    if (hs > 0 && now >= hs) {
        atomic_fetch_add_explicit(&g_slots[tid].total_hold_ns, now - hs, memory_order_relaxed);
    }
    int expected = tid;
    atomic_compare_exchange_strong_explicit(
        &g_res_owner[res_id], &expected, -1, memory_order_release, memory_order_relaxed);
    push_event(tid, EV_LOCK_REL, res_id, now);
}

void obs_on_retry(int tid, int res_id) {
    if (tid < 0 || tid >= g_num_threads) return;
    uint64_t now = obs_now_ns();
    atomic_fetch_add_explicit(&g_slots[tid].retry_count, 1, memory_order_relaxed);
    push_event(tid, EV_TRYLOCK_FAIL, res_id, now);
}

void obs_on_progress(int tid) {
    if (tid < 0 || tid >= g_num_threads) return;
    uint64_t now = obs_now_ns();
    atomic_fetch_add_explicit(&g_slots[tid].progress_count, 1, memory_order_relaxed);
    push_event(tid, EV_PROGRESS, -1, now);
}

/* Monitor rut su kien tu ring buffer cua tat ca worker ra events.jsonl */
static void drain_all_rings(void) {
    if (!g_fp_events) return;
    for (int t = 0; t < g_num_threads; t++) {
        ThreadSlot *s = &g_slots[t];
        size_t tail = atomic_load_explicit(&s->tail, memory_order_relaxed);
        size_t head = atomic_load_explicit(&s->head, memory_order_acquire);

        while (tail != head) {
            ObsEvent ev = s->ring[tail];
            fprintf(g_fp_events,
                    "{\"ts_ns\":%llu,\"tid\":%d,\"event\":\"%s\",\"res_id\":%d,\"seq\":%u}\n",
                    (unsigned long long)ev.ts_ns, ev.tid,
                    event_name(ev.type), ev.res_id, ev.seq);
            tail = (tail + 1) & RING_MASK;
        }
        atomic_store_explicit(&s->tail, tail, memory_order_release);
    }
}

static void take_snapshot(ObsSnapshot *snap) {
    snap->ts_ns = obs_now_ns();
    snap->num_threads = g_num_threads;
    snap->num_resources = g_num_resources;

    for (int r = 0; r < g_num_resources; r++) {
        snap->res_owner[r] = atomic_load_explicit(&g_res_owner[r], memory_order_acquire);
    }
    for (int t = 0; t < g_num_threads; t++) {
        ThreadSlot *s = &g_slots[t];
        snap->active[t]         = atomic_load_explicit(&s->active, memory_order_acquire);
        snap->waiting_res[t]    = atomic_load_explicit(&s->waiting_res, memory_order_acquire);
        snap->wait_start_ns[t]  = atomic_load_explicit(&s->wait_start_ns, memory_order_relaxed);
        snap->progress_count[t] = atomic_load_explicit(&s->progress_count, memory_order_relaxed);
        snap->retry_count[t]    = atomic_load_explicit(&s->retry_count, memory_order_relaxed);
        snap->lock_acq_count[t] = atomic_load_explicit(&s->lock_acq_count, memory_order_relaxed);
        snap->total_wait_ns[t]  = atomic_load_explicit(&s->total_wait_ns, memory_order_relaxed);
        snap->total_hold_ns[t]  = atomic_load_explicit(&s->total_hold_ns, memory_order_relaxed);
    }
}

static void write_wfg_json(const ObsSnapshot *snap, const WfgGraph *g,
                           const WfgCycle *cycle, const FaultReport *rep) {
    if (!g_fp_wfg) return;
    fprintf(g_fp_wfg, "%s  {\"ts_ns\":%llu,\"class\":\"%s\",\"detection_latency_ms\":%.3f,\"edges\":[",
            g_first_wfg_entry ? "" : ",\n",
            (unsigned long long)snap->ts_ns,
            fault_class_name(rep->fault),
            rep->detection_latency_ms);
    g_first_wfg_entry = false;

    bool first_edge = true;
    for (int u = 0; u < g->num_threads; u++) {
        for (int v = 0; v < g->num_threads; v++) {
            if (g->adj[u][v] >= 0) {
                fprintf(g_fp_wfg, "%s{\"from\":%d,\"to\":%d,\"res\":%d}",
                        first_edge ? "" : ",", u, v, g->adj[u][v]);
                first_edge = false;
            }
        }
    }

    fprintf(g_fp_wfg, "],\"cycle_detected\":%s,\"cycle_threads\":[",
            cycle->found ? "true" : "false");
    for (int i = 0; i < cycle->length; i++) {
        fprintf(g_fp_wfg, "%s%d", (i == 0) ? "" : ",", cycle->threads[i]);
    }
    fprintf(g_fp_wfg, "],\"cycle_resources\":[");
    for (int i = 0; i < cycle->length; i++) {
        fprintf(g_fp_wfg, "%s%d", (i == 0) ? "" : ",", cycle->resources[i]);
    }
    fprintf(g_fp_wfg, "]}");
}

static void write_counters_csv(const ObsSnapshot *snap, const ObsSnapshot *prev,
                               bool has_prev, const FaultReport *rep) {
    if (!g_fp_csv) return;
    for (int t = 0; t < snap->num_threads; t++) {
        if (!snap->active[t]) continue;
        uint64_t dp = has_prev ? (snap->progress_count[t] - prev->progress_count[t]) : 0;
        uint64_t dr = has_prev ? (snap->retry_count[t]    - prev->retry_count[t])    : 0;
        double wait_ms = (double)snap->total_wait_ns[t] / 1e6;
        double hold_ms = (double)snap->total_hold_ns[t] / 1e6;
        fprintf(g_fp_csv, "%llu,%d,%d,%llu,%llu,%.3f,%.3f,%s,%.3f\n",
                (unsigned long long)snap->ts_ns, t, snap->waiting_res[t],
                (unsigned long long)dp, (unsigned long long)dr,
                wait_ms, hold_ms,
                fault_class_name(rep->fault), rep->detection_latency_ms);
    }
}

static void *monitor_loop(void *arg) {
    (void)arg;
    ClassifierState cstate;
    classifier_init(&cstate);

    struct timespec req;
    req.tv_sec  = g_poll_ms / 1000;
    req.tv_nsec = (long)(g_poll_ms % 1000) * 1000000L;

    while (atomic_load_explicit(&g_running, memory_order_acquire)) {
        drain_all_rings();

        ObsSnapshot snap;
        take_snapshot(&snap);

        WfgGraph g;
        WfgCycle cycle;
        wfg_build_from_snapshot(&g, &snap);
        wfg_detect_cycle(&g, &cycle);

        ObsSnapshot prev_copy = cstate.prev_snap;
        bool had_prev = cstate.has_prev;
        FaultReport rep = classifier_evaluate(&cstate, &snap, &cycle);

        pthread_mutex_lock(&g_report_mtx);
        g_latest_report = rep;
        pthread_mutex_unlock(&g_report_mtx);

        write_wfg_json(&snap, &g, &cycle, &rep);
        write_counters_csv(&snap, &prev_copy, had_prev, &rep);

        nanosleep(&req, NULL);
    }

    drain_all_rings();
    return NULL;
}

int obs_init(int num_threads, int num_resources, const char *out_dir, int poll_ms) {
    if (num_threads <= 0 || num_threads > MAX_THREADS ||
        num_resources <= 0 || num_resources > MAX_RESOURCES) {
        return -1;
    }
    g_num_threads   = num_threads;
    g_num_resources = num_resources;
    g_poll_ms       = (poll_ms > 0) ? poll_ms : 20;
    g_first_wfg_entry = true;

    memset(g_slots, 0, sizeof(g_slots));
    memset(&g_latest_report, 0, sizeof(g_latest_report));
    for (int t = 0; t < MAX_THREADS; t++) {
        atomic_init(&g_slots[t].waiting_res, -1);
    }
    for (int r = 0; r < MAX_RESOURCES; r++) {
        atomic_init(&g_res_owner[r], -1);
    }

    char path[256];
    snprintf(path, sizeof(path), "%s/events.jsonl", out_dir);
    g_fp_events = fopen(path, "w");
    snprintf(path, sizeof(path), "%s/wfg_snapshots.json", out_dir);
    g_fp_wfg = fopen(path, "w");
    snprintf(path, sizeof(path), "%s/counters.csv", out_dir);
    g_fp_csv = fopen(path, "w");

    if (!g_fp_events || !g_fp_wfg || !g_fp_csv) return -1;

    fprintf(g_fp_wfg, "[\n");
    fprintf(g_fp_csv,
            "ts_ns,tid,waiting_res,delta_progress,delta_retry,total_wait_ms,total_hold_ms,class,detection_latency_ms\n");
    return 0;
}

int obs_start_monitor(void) {
    atomic_store_explicit(&g_running, true, memory_order_release);
    return pthread_create(&g_monitor_tid, NULL, monitor_loop, NULL);
}

void obs_stop_monitor(void) {
    if (!atomic_load_explicit(&g_running, memory_order_acquire)) return;
    atomic_store_explicit(&g_running, false, memory_order_release);
    pthread_join(g_monitor_tid, NULL);

    if (g_fp_wfg) {
        fprintf(g_fp_wfg, "\n]\n");
        fclose(g_fp_wfg);
        g_fp_wfg = NULL;
    }
    if (g_fp_events) { fclose(g_fp_events); g_fp_events = NULL; }
    if (g_fp_csv)    { fclose(g_fp_csv);    g_fp_csv = NULL; }
}

FaultReport obs_get_latest_report(void) {
    FaultReport copy;
    pthread_mutex_lock(&g_report_mtx);
    copy = g_latest_report;
    pthread_mutex_unlock(&g_report_mtx);
    return copy;
}