#define _POSIX_C_SOURCE 200809L
#include "observer.h"
#include <pthread.h>
#include <sched.h>
#include <stdbool.h>
#include <stdio.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

static pthread_mutex_t m0 = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t m1 = PTHREAD_MUTEX_INITIALIZER;
static pthread_barrier_t bar;
static atomic_bool stop_scenario = false;
static atomic_int  live_ready = 0;

static void sleep_ms(long ms) {
    struct timespec ts;
    ts.tv_sec  = ms / 1000;
    ts.tv_nsec = (ms % 1000) * 1000000L;
    nanosleep(&ts, NULL);
}

/* 1. Normal Slow Control: giu lock 2 giay, khong chu trinh */
static void *slow_control_worker(void *arg) {
    int tid = *(int *)arg;
    obs_register_thread(tid);
    obs_on_lock_req(tid, 0);
    pthread_mutex_lock(&m0);
    obs_on_lock_acq(tid, 0);

    sleep_ms(2000);
    obs_on_progress(tid);

    obs_on_lock_rel(tid, 0);
    pthread_mutex_unlock(&m0);
    obs_unregister_thread(tid);
    return NULL;
}

/* 2. Livelock: 2 luong giu lock dau, trylock lock thu 2 that bai va rollback lien tuc */
static void *livelock_worker(void *arg) {
    int tid = *(int *)arg;
    obs_register_thread(tid);
    int first  = (tid == 0) ? 0 : 1;
    int second = (tid == 0) ? 1 : 0;
    pthread_mutex_t *m_first  = (first == 0) ? &m0 : &m1;
    pthread_mutex_t *m_second = (second == 0) ? &m0 : &m1;
    int gen = 0;

    while (!atomic_load(&stop_scenario)) {
        obs_on_lock_req(tid, first);
        pthread_mutex_lock(m_first);
        obs_on_lock_acq(tid, first);

        /* Cho ca 2 luong cung giu xong lock dau, thoat ngay neu het gio */
        atomic_fetch_add(&live_ready, 1);
        int target = (gen + 1) * 2;
        while (atomic_load(&live_ready) < target && !atomic_load(&stop_scenario)) {
            sched_yield();
        }
        if (atomic_load(&stop_scenario)) {
            obs_on_lock_rel(tid, first);
            pthread_mutex_unlock(m_first);
            break;
        }

        obs_on_lock_req(tid, second);
        if (pthread_mutex_trylock(m_second) == 0) {
            obs_on_lock_acq(tid, second);
            obs_on_progress(tid);
            obs_on_lock_rel(tid, second);
            pthread_mutex_unlock(m_second);
            obs_on_lock_rel(tid, first);
            pthread_mutex_unlock(m_first);
            break;
        }

        obs_on_retry(tid, second);
        obs_on_lock_rel(tid, first);
        pthread_mutex_unlock(m_first);
        sleep_ms(2);
        gen++;
    }
    obs_unregister_thread(tid);
    return NULL;
}

/* 3. Starvation: T0 chiem R0 lien tuc khien T2 doi > 500ms trong khi T1 van co progress */
static void *starve_hog_worker(void *arg) {
    int tid = *(int *)arg;
    obs_register_thread(tid);
    while (!atomic_load(&stop_scenario)) {
        obs_on_lock_req(tid, 0);
        pthread_mutex_lock(&m0);
        obs_on_lock_acq(tid, 0);
        sleep_ms(320);
        obs_on_lock_rel(tid, 0);
        pthread_mutex_unlock(&m0);
    }
    obs_unregister_thread(tid);
    return NULL;
}

static void *starve_active_worker(void *arg) {
    int tid = *(int *)arg;
    obs_register_thread(tid);
    while (!atomic_load(&stop_scenario)) {
        obs_on_lock_req(tid, 1);
        pthread_mutex_lock(&m1);
        obs_on_lock_acq(tid, 1);
        sleep_ms(20);
        obs_on_progress(tid);
        obs_on_lock_rel(tid, 1);
        pthread_mutex_unlock(&m1);
        sleep_ms(10);
    }
    obs_unregister_thread(tid);
    return NULL;
}

static void *starve_victim_worker(void *arg) {
    int tid = *(int *)arg;
    obs_register_thread(tid);
    sleep_ms(30);
    obs_on_lock_req(tid, 0);
    pthread_mutex_lock(&m0);
    obs_on_lock_acq(tid, 0);
    obs_on_progress(tid);
    obs_on_lock_rel(tid, 0);
    pthread_mutex_unlock(&m0);
    obs_unregister_thread(tid);
    return NULL;
}

/* 4. Contention / Convoy: 4 luong xep hang chung tren 1 tai nguyen R0 */
static void *convoy_worker(void *arg) {
    int tid = *(int *)arg;
    obs_register_thread(tid);
    for (int i = 0; i < 3 && !atomic_load(&stop_scenario); i++) {
        obs_on_lock_req(tid, 0);
        pthread_mutex_lock(&m0);
        obs_on_lock_acq(tid, 0);

        sleep_ms(120);
        obs_on_progress(tid);

        obs_on_lock_rel(tid, 0);
        pthread_mutex_unlock(&m0);
        sched_yield();
    }
    obs_unregister_thread(tid);
    return NULL;
}

/* 5. Deadlock: 2 luong khoa cheo R0 va R1 */
static void *deadlock_worker(void *arg) {
    int tid = *(int *)arg;
    obs_register_thread(tid);
    int first  = (tid == 0) ? 0 : 1;
    int second = (tid == 0) ? 1 : 0;
    pthread_mutex_t *m_first  = (first == 0) ? &m0 : &m1;
    pthread_mutex_t *m_second = (second == 0) ? &m0 : &m1;

    obs_on_lock_req(tid, first);
    pthread_mutex_lock(m_first);
    obs_on_lock_acq(tid, first);

    pthread_barrier_wait(&bar);

    obs_on_lock_req(tid, second);
    pthread_mutex_lock(m_second);
    obs_on_lock_acq(tid, second);
    return NULL;
}

int main(void) {
    int ids[4] = {0, 1, 2, 3};

    /* --- TEST 1: NORMAL SLOW --- */
    mkdir("logs_slow", 0755);
    obs_init(1, 2, "logs_slow", 20);
    obs_start_monitor();
    pthread_t ts;
    pthread_create(&ts, NULL, slow_control_worker, &ids[0]);
    pthread_join(ts, NULL);
    FaultReport r1 = obs_get_latest_report();
    obs_stop_monitor();
    printf("[1. Normal Slow] Class=%s (ky vong NORMAL_SLOW)\n", fault_class_name(r1.fault));
    fflush(stdout);

    /* --- TEST 2: LIVELOCK --- */
    mkdir("logs_livelock", 0755);
    atomic_store(&stop_scenario, false);
    atomic_store(&live_ready, 0);
    obs_init(2, 2, "logs_livelock", 20);
    obs_start_monitor();
    pthread_t tl0, tl1;
    pthread_create(&tl0, NULL, livelock_worker, &ids[0]);
    pthread_create(&tl1, NULL, livelock_worker, &ids[1]);
    sleep_ms(350);
    FaultReport r2 = obs_get_latest_report();
    atomic_store(&stop_scenario, true);
    pthread_join(tl0, NULL);
    pthread_join(tl1, NULL);
    obs_stop_monitor();
    printf("[2. Livelock]    Class=%s | Latency=%.2f ms (ky vong LIVELOCK)\n",
           fault_class_name(r2.fault), r2.detection_latency_ms);
    fflush(stdout);

    /* --- TEST 3: STARVATION --- */
    mkdir("logs_starvation", 0755);
    atomic_store(&stop_scenario, false);
    obs_init(3, 2, "logs_starvation", 20);
    obs_start_monitor();
    pthread_t st0, st1, st2;
    pthread_create(&st0, NULL, starve_hog_worker, &ids[0]);
    pthread_create(&st1, NULL, starve_active_worker, &ids[1]);
    pthread_create(&st2, NULL, starve_victim_worker, &ids[2]);
    sleep_ms(650);
    FaultReport r3 = obs_get_latest_report();
    atomic_store(&stop_scenario, true);
    pthread_join(st0, NULL);
    pthread_join(st1, NULL);
    pthread_join(st2, NULL);
    obs_stop_monitor();
    printf("[3. Starvation]  Class=%s | Victim=T%d | Latency=%.2f ms (ky vong STARVATION)\n",
           fault_class_name(r3.fault), r3.affected_tid, r3.detection_latency_ms);
    fflush(stdout);

    /* --- TEST 4: CONTENTION / CONVOY --- */
    mkdir("logs_convoy", 0755);
    atomic_store(&stop_scenario, false);
    obs_init(4, 2, "logs_convoy", 20);
    obs_start_monitor();
    pthread_t cv[4];
    for (int i = 0; i < 4; i++) {
        pthread_create(&cv[i], NULL, convoy_worker, &ids[i]);
    }
    sleep_ms(200);
    FaultReport r4 = obs_get_latest_report();
    for (int i = 0; i < 4; i++) {
        pthread_join(cv[i], NULL);
    }
    obs_stop_monitor();
    printf("[4. Convoy]      Class=%s | Contended=R%d | Latency=%.2f ms (ky vong CONTENTION_CONVOY)\n",
           fault_class_name(r4.fault), r4.contended_res, r4.detection_latency_ms);
    fflush(stdout);

    /* --- TEST 5: DEADLOCK --- */
    mkdir("logs_deadlock", 0755);
    pthread_barrier_init(&bar, NULL, 2);
    obs_init(2, 2, "logs_deadlock", 20);
    obs_start_monitor();
    pthread_t td0, td1;
    pthread_create(&td0, NULL, deadlock_worker, &ids[0]);
    pthread_create(&td1, NULL, deadlock_worker, &ids[1]);
    sleep_ms(250);
    FaultReport r5 = obs_get_latest_report();
    obs_stop_monitor();
    printf("[5. Deadlock]    Class=%s | Latency=%.2f ms | Cycle: ",
           fault_class_name(r5.fault), r5.detection_latency_ms);
    for (int i = 0; i < r5.cycle.length; i++) {
        printf("T%d --(R%d)--> ", r5.cycle.threads[i], r5.cycle.resources[i]);
    }
    printf("T%d\n", r5.cycle.threads[0]);
    fflush(stdout);

    _exit(0);
}