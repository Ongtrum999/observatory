#ifndef WFG_H
#define WFG_H

#include "observer.h"

typedef struct {
    int num_threads;
    /* adj[u][v] >= 0 la res_id tao canh u -> v; -1 la khong co canh */
    int adj[MAX_THREADS][MAX_THREADS];
} WfgGraph;

void wfg_build_from_snapshot(WfgGraph *g, const ObsSnapshot *snap);
bool wfg_detect_cycle(const WfgGraph *g, WfgCycle *out_cycle);
bool wfg_cycles_equal(const WfgCycle *a, const WfgCycle *b);

#endif