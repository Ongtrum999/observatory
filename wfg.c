#include "wfg.h"
#include <string.h>

enum { WHITE = 0, GRAY = 1, BLACK = 2 };

void wfg_build_from_snapshot(WfgGraph *g, const ObsSnapshot *snap) {
    g->num_threads = snap->num_threads;
    for (int i = 0; i < MAX_THREADS; i++) {
        for (int j = 0; j < MAX_THREADS; j++) {
            g->adj[i][j] = -1;
        }
    }

    for (int ti = 0; ti < snap->num_threads; ti++) {
        if (!snap->active[ti]) continue;
        int r = snap->waiting_res[ti];
        if (r >= 0 && r < snap->num_resources) {
            int tj = snap->res_owner[r];
            if (tj >= 0 && tj < snap->num_threads) {
                g->adj[ti][tj] = r;
            }
        }
    }
}

static void canonicalize_cycle(WfgCycle *c) {
    if (!c->found || c->length <= 1) return;
    int min_idx = 0;
    for (int i = 1; i < c->length; i++) {
        if (c->threads[i] < c->threads[min_idx]) {
            min_idx = i;
        }
    }
    if (min_idx == 0) return;

    int tmp_t[MAX_THREADS], tmp_r[MAX_THREADS];
    for (int i = 0; i < c->length; i++) {
        int src = (min_idx + i) % c->length;
        tmp_t[i] = c->threads[src];
        tmp_r[i] = c->resources[src];
    }
    memcpy(c->threads, tmp_t, sizeof(int) * (size_t)c->length);
    memcpy(c->resources, tmp_r, sizeof(int) * (size_t)c->length);
}

static bool dfs_visit(const WfgGraph *g, int u, int *color,
                      int *parent, int *parent_res, WfgCycle *out) {
    color[u] = GRAY;

    for (int v = 0; v < g->num_threads; v++) {
        int res = g->adj[u][v];
        if (res < 0) continue;

        if (color[v] == GRAY) {
            /* Phat hien chu trinh: truy vet nguoc tu u ve v */
            int tmp_t[MAX_THREADS];
            int tmp_r[MAX_THREADS];
            int len = 0;

            int curr = u;
            int out_res = res;
            while (len < MAX_THREADS) {
                tmp_t[len] = curr;
                tmp_r[len] = out_res;
                len++;
                if (curr == v) break;
                out_res = parent_res[curr];
                curr = parent[curr];
                if (curr < 0) break;
            }

            /* Dao nguoc de dung thu tu chieu mui ten: T_a -> T_b -> ... -> T_a */
            out->found = true;
            out->length = len;
            for (int i = 0; i < len; i++) {
                out->threads[i] = tmp_t[len - 1 - i];
                out->resources[i] = tmp_r[len - 1 - i];
            }
            canonicalize_cycle(out);
            return true;
        }

        if (color[v] == WHITE) {
            parent[v] = u;
            parent_res[v] = res;
            if (dfs_visit(g, v, color, parent, parent_res, out)) {
                return true;
            }
        }
    }

    color[u] = BLACK;
    return false;
}

bool wfg_detect_cycle(const WfgGraph *g, WfgCycle *out_cycle) {
    memset(out_cycle, 0, sizeof(*out_cycle));
    int color[MAX_THREADS] = {0};
    int parent[MAX_THREADS];
    int parent_res[MAX_THREADS];

    for (int i = 0; i < MAX_THREADS; i++) {
        parent[i] = -1;
        parent_res[i] = -1;
    }

    for (int i = 0; i < g->num_threads; i++) {
        if (color[i] == WHITE) {
            if (dfs_visit(g, i, color, parent, parent_res, out_cycle)) {
                return true;
            }
        }
    }
    return false;
}

bool wfg_cycles_equal(const WfgCycle *a, const WfgCycle *b) {
    if (!a->found || !b->found || a->length != b->length) return false;
    for (int i = 0; i < a->length; i++) {
        if (a->threads[i] != b->threads[i] ||
            a->resources[i] != b->resources[i]) {
            return false;
        }
    }
    return true;
}