#ifndef OBSERVER_H
#define OBSERVER_H

#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stddef.h>

#define MAX_THREADS    16
#define MAX_RESOURCES  16
#define RING_SIZE      1024  /* Bat buoc la luy thua cua 2 */
#define RING_MASK      (RING_SIZE - 1)

typedef enum {
    EV_LOCK_REQ = 0,
    EV_LOCK_ACQ,
    EV_LOCK_REL,
    EV_TRYLOCK_FAIL,
    EV_PROGRESS
} EventType;

typedef enum {
    STATE_NORMAL_SLOW = 0,
    FAULT_DEADLOCK,
    FAULT_LIVELOCK,
    FAULT_STARVATION,
    FAULT_CONTENTION_CONVOY
} FaultClass;

typedef struct {
    uint64_t ts_ns;
    int32_t  tid;
    int32_t  res_id;
    uint32_t type;
    uint32_t seq;
} ObsEvent;

/* Can chinh 64-byte tranh false sharing giua cac CPU core */
typedef struct {
    _Alignas(64) atomic_size_t head;  /* Chi worker ghi */
    _Alignas(64) atomic_size_t tail;  /* Chi monitor ghi */

    atomic_bool          active;
    atomic_int           waiting_res;     /* -1 neu khong cho lock */
    atomic_uint_least64_t wait_start_ns;
    atomic_uint_least64_t hold_start_ns;
    atomic_uint_least64_t progress_count;
    atomic_uint_least64_t retry_count;
    atomic_uint_least64_t lock_acq_count;
    atomic_uint_least64_t total_wait_ns;
    atomic_uint_least64_t total_hold_ns;
    atomic_uint_least64_t dropped_events;
    uint32_t             local_seq;

    ObsEvent ring[RING_SIZE];
} ThreadSlot;

/* Snapshot tinh ma monitor doc duoc tai 1 thoi diem */
typedef struct {
    uint64_t ts_ns;
    int      num_threads;
    int      num_resources;
    bool     active[MAX_THREADS];
    int      waiting_res[MAX_THREADS];
    uint64_t wait_start_ns[MAX_THREADS];
    uint64_t progress_count[MAX_THREADS];
    uint64_t retry_count[MAX_THREADS];
    uint64_t lock_acq_count[MAX_THREADS];
    uint64_t total_wait_ns[MAX_THREADS];
    uint64_t total_hold_ns[MAX_THREADS];
    int      res_owner[MAX_RESOURCES];
} ObsSnapshot;

typedef struct {
    bool found;
    int  length;
    int  threads[MAX_THREADS];
    int  resources[MAX_THREADS]; /* threads[i] cho resources[i] */
} WfgCycle;

typedef struct {
    FaultClass fault;
    uint64_t   detected_ts_ns;
    uint64_t   onset_ts_ns;
    double     detection_latency_ms;
    int        affected_tid;     /* Dung cho starvation */
    int        contended_res;    /* Dung cho convoy */
    WfgCycle   cycle;            /* Dung cho deadlock */
} FaultReport;

typedef struct {
    bool     has_prev;
    ObsSnapshot prev_snap;
    WfgCycle prev_cycle;
    int      cycle_streak;
    uint64_t livelock_stall_start_ns;
    uint64_t first_detect_ns[5]; /* Luu moc phat hien dau tien cho tung loai */
} ClassifierState;

/* === API danh cho Worker Threads (do tre thap, lock-free) === */
uint64_t obs_now_ns(void);
void obs_register_thread(int tid);
void obs_unregister_thread(int tid);
void obs_on_lock_req(int tid, int res_id);
void obs_on_lock_acq(int tid, int res_id);
void obs_on_lock_rel(int tid, int res_id);
void obs_on_retry(int tid, int res_id);
void obs_on_progress(int tid);

/* === API dieu khien Observability Engine === */
int  obs_init(int num_threads, int num_resources, const char *out_dir, int poll_ms);
int  obs_start_monitor(void);
void obs_stop_monitor(void);
FaultReport obs_get_latest_report(void);

/* === API Classifier (cai dat trong classifier.c) === */
void classifier_init(ClassifierState *st);
FaultReport classifier_evaluate(ClassifierState *st,
                                const ObsSnapshot *snap,
                                const WfgCycle *cycle);
const char *fault_class_name(FaultClass fc);

#endif