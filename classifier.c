#include "observer.h"
#include "wfg.h"
#include <string.h>

/* Nguong dinh luong - dieu chinh theo tan suat monitor (mac dinh 20ms) */
#define DEADLOCK_CONFIRM_TICKS    2
#define LIVELOCK_RETRY_RATE_MIN   50.0          /* >= 50 retry / giay */
#define LIVELOCK_STALL_NS         200000000ULL  /* 200 ms khong co progress */
#define STARVATION_WAIT_NS        500000000ULL  /* 500 ms bi chan trong khi luong khac chay */
#define CONVOY_QUEUE_THRESHOLD    3             /* >= 3 luong cung cho 1 lock */

const char *fault_class_name(FaultClass fc) {
    switch (fc) {
        case STATE_NORMAL_SLOW:       return "NORMAL_SLOW";
        case FAULT_DEADLOCK:          return "DEADLOCK";
        case FAULT_LIVELOCK:          return "LIVELOCK";
        case FAULT_STARVATION:        return "STARVATION";
        case FAULT_CONTENTION_CONVOY: return "CONTENTION_CONVOY";
        default:                      return "UNKNOWN";
    }
}

void classifier_init(ClassifierState *st) {
    memset(st, 0, sizeof(*st));
}

FaultReport classifier_evaluate(ClassifierState *st,
                                const ObsSnapshot *snap,
                                const WfgCycle *cycle) {
    FaultReport rep;
    memset(&rep, 0, sizeof(rep));
    rep.fault = STATE_NORMAL_SLOW;
    rep.detected_ts_ns = snap->ts_ns;
    rep.affected_tid = -1;
    rep.contended_res = -1;

    if (!st->has_prev) {
        st->prev_snap = *snap;
        st->prev_cycle = *cycle;
        st->cycle_streak = cycle->found ? 1 : 0;
        st->has_prev = true;
        return rep;
    }

    double dt_sec = (double)(snap->ts_ns - st->prev_snap.ts_ns) / 1e9;
    if (dt_sec <= 0.0) dt_sec = 1e-6;

    /* 1. Kiem tra DEADLOCK: chu trinh WFG ben vung va wait_start_ns khong doi */
    if (cycle->found) {
        if (wfg_cycles_equal(cycle, &st->prev_cycle)) {
            bool unchanged_wait = true;
            uint64_t latest_wait_start = 0;
            for (int i = 0; i < cycle->length; i++) {
                int tid = cycle->threads[i];
                if (snap->wait_start_ns[tid] != st->prev_snap.wait_start_ns[tid] ||
                    snap->progress_count[tid] != st->prev_snap.progress_count[tid]) {
                    unchanged_wait = false;
                    break;
                }
                if (snap->wait_start_ns[tid] > latest_wait_start) {
                    latest_wait_start = snap->wait_start_ns[tid];
                }
            }
            if (unchanged_wait) {
                st->cycle_streak++;
            } else {
                st->cycle_streak = 1;
            }

            if (st->cycle_streak >= DEADLOCK_CONFIRM_TICKS) {
                rep.fault = FAULT_DEADLOCK;
                rep.cycle = *cycle;
                rep.onset_ts_ns = latest_wait_start;
                if (st->first_detect_ns[FAULT_DEADLOCK] == 0) {
                    st->first_detect_ns[FAULT_DEADLOCK] = snap->ts_ns;
                }
                if (snap->ts_ns >= latest_wait_start && latest_wait_start > 0) {
                    rep.detection_latency_ms =
                        (double)(st->first_detect_ns[FAULT_DEADLOCK] - latest_wait_start) / 1e6;
                }
                st->prev_snap = *snap;
                st->prev_cycle = *cycle;
                return rep;
            }
        } else {
            st->cycle_streak = 1;
        }
    } else {
        st->cycle_streak = 0;
    }

    /* Tinh tong delta progress, retry va dem so luong dang cho tung tai nguyen */
    uint64_t total_d_prog = 0;
    uint64_t total_d_retry = 0;
    uint64_t total_d_acq = 0;
    int active_count = 0;
    int waiters_per_res[MAX_RESOURCES] = {0};

    for (int t = 0; t < snap->num_threads; t++) {
        if (!snap->active[t]) continue;
        active_count++;
        total_d_prog  += (snap->progress_count[t] - st->prev_snap.progress_count[t]);
        total_d_retry += (snap->retry_count[t]    - st->prev_snap.retry_count[t]);
        total_d_acq   += (snap->lock_acq_count[t] - st->prev_snap.lock_acq_count[t]);
        int r = snap->waiting_res[t];
        if (r >= 0 && r < snap->num_resources) {
            waiters_per_res[r]++;
        }
    }

    double retry_rate = (double)total_d_retry / dt_sec;

    /* 2. Kiem tra LIVELOCK: khong co chu trinh, khong tien do, bao retry */
    if (active_count > 0 && total_d_prog == 0 && retry_rate >= LIVELOCK_RETRY_RATE_MIN) {
        if (st->livelock_stall_start_ns == 0) {
            st->livelock_stall_start_ns = st->prev_snap.ts_ns;
        }
        if (snap->ts_ns - st->livelock_stall_start_ns >= LIVELOCK_STALL_NS) {
            rep.fault = FAULT_LIVELOCK;
            rep.onset_ts_ns = st->livelock_stall_start_ns;
            if (st->first_detect_ns[FAULT_LIVELOCK] == 0) {
                st->first_detect_ns[FAULT_LIVELOCK] = snap->ts_ns;
            }
            rep.detection_latency_ms =
                (double)(st->first_detect_ns[FAULT_LIVELOCK] - rep.onset_ts_ns) / 1e6;
            st->prev_snap = *snap;
            st->prev_cycle = *cycle;
            return rep;
        }
    } else if (total_d_prog > 0) {
        st->livelock_stall_start_ns = 0;
    }

    /* 3. Kiem tra STARVATION: he thong van co tien do nhung >=1 luong bi bo doi lau */
    if (total_d_prog > 0 || total_d_acq > 0) {
        for (int t = 0; t < snap->num_threads; t++) {
            if (!snap->active[t]) continue;
            uint64_t d_prog = snap->progress_count[t] - st->prev_snap.progress_count[t];
            if (snap->waiting_res[t] >= 0 && d_prog == 0 && snap->wait_start_ns[t] > 0) {
                uint64_t wait_dur = snap->ts_ns - snap->wait_start_ns[t];
                if (wait_dur >= STARVATION_WAIT_NS) {
                    rep.fault = FAULT_STARVATION;
                    rep.affected_tid = t;
                    rep.onset_ts_ns = snap->wait_start_ns[t];
                    if (st->first_detect_ns[FAULT_STARVATION] == 0) {
                        st->first_detect_ns[FAULT_STARVATION] = snap->ts_ns;
                    }
                    rep.detection_latency_ms =
                        (double)(st->first_detect_ns[FAULT_STARVATION] - rep.onset_ts_ns) / 1e6;
                    st->prev_snap = *snap;
                    st->prev_cycle = *cycle;
                    return rep;
                }
            }
        }
    }

    /* 4. Kiem tra CONTENTION / FUTEX CONVOY: un tac hang doi tren 1 tai nguyen */
    for (int r = 0; r < snap->num_resources; r++) {
        if (waiters_per_res[r] >= CONVOY_QUEUE_THRESHOLD) {
            uint64_t earliest_wait = UINT64_MAX;
            for (int t = 0; t < snap->num_threads; t++) {
                if (snap->active[t] && snap->waiting_res[t] == r &&
                    snap->wait_start_ns[t] > 0 && snap->wait_start_ns[t] < earliest_wait) {
                    earliest_wait = snap->wait_start_ns[t];
                }
            }
            rep.fault = FAULT_CONTENTION_CONVOY;
            rep.contended_res = r;
            rep.onset_ts_ns = (earliest_wait == UINT64_MAX) ? snap->ts_ns : earliest_wait;
            if (st->first_detect_ns[FAULT_CONTENTION_CONVOY] == 0) {
                st->first_detect_ns[FAULT_CONTENTION_CONVOY] = snap->ts_ns;
            }
            rep.detection_latency_ms =
                (double)(st->first_detect_ns[FAULT_CONTENTION_CONVOY] - rep.onset_ts_ns) / 1e6;
            break;
        }
    }

    st->prev_snap = *snap;
    st->prev_cycle = *cycle;
    return rep;
}