/*
 * Backtracking test case, derived from
 * my solution for https://open.kattis.com/problems/kenken
 *
 * added Fall 2024
 *
 * @author Godmar Back
 *
 * Backtracking with no pruning in this version.
 * Also no combinatorics (the problem can solved more efficiently).
 */
#include <stdio.h>
#include <stdbool.h>
#include <stdlib.h>
#include <assert.h>
#include <getopt.h>
#include <linux/limits.h>
#include "threadpool.h"
#include "threadpool_lib.h"

static int max_parallel_depth = 5;
#define MAX_N 9
#define MAX_M 10
static int n, m, t;
static int rc[MAX_M][2];
static int minr, maxr, minc, maxc;

typedef bool (*Canopfun)(int a, int b);
typedef bool (*Prunefun)(int a, int b);
typedef int (*Opfun)(int a, int b);

struct BacktrackingTask {
    int colused[MAX_N];
    int rowused[MAX_N];
    Canopfun canopfun;
    Opfun opfun;
    int unit;
    int target;
    int i;
    int depth;
};

static int max(int a, int b) { return a > b ? a : b; }
static int min(int a, int b) { return a < b ? a : b; }

static
void *backtrack(struct thread_pool *pool, void *_task)
{
    struct BacktrackingTask *task = _task;
    int i = task->i;
    if (i == m) {
        uintptr_t rc = task->target == task->unit ? 1 : 0;
        return (void *)rc;
    } else {
        struct future *subtask_futures[2*MAX_N];
        struct BacktrackingTask *subtask_data[2*MAX_N];
        int nf = 0;
        uintptr_t answer = 0;
        int nr = rc[i][0] - minr;
        int nc = rc[i][1] - minc;
        long left = ((1<<n) - 1) & ~(task->colused[nc] | task->rowused[nr]);
        while (left != 0) {
            long t = left & -left;
            int d = __builtin_ctzl(left);
            if (task->canopfun(task->target, d+1)) {
                int oldc = task->colused[nc];
                task->colused[nc] |= 1<<d;
                int oldr = task->rowused[nr];
                task->rowused[nr] |= 1<<d;
                int nt = task->opfun(task->target, d+1);

                if (task->depth < max_parallel_depth) {
                    struct BacktrackingTask *sub = subtask_data[nf] = malloc(sizeof *sub);
                    *sub = *task;
                    sub->target = nt;
                    sub->i++;
                    sub->depth++;
                    assert (nf < 2*MAX_N);
                    subtask_futures[nf++] = thread_pool_submit(pool, backtrack, sub);
                } else {
                    int ot = task->target;
                    task->target = nt;
                    task->i++;
                    task->depth++;
                    answer += (uintptr_t) backtrack(pool, task);
                    task->depth--;
                    task->i--;
                    task->target = ot;
                }
                task->colused[nc] = oldc;
                task->rowused[nr] = oldr;
            }
            left ^= t;
        }
        for (int i = nf - 1; i >= 0; i--) {
            void *res = future_get(subtask_futures[i]);
            future_free(subtask_futures[i]);
            free(subtask_data[i]);
            answer += (uintptr_t)res;
        }   
        return (void *)answer;
    }
}

static bool cansub(int a, int b) {
    return a >= b;
};

static int sub(int a, int b) {
    return a - b;
};

static bool candivide(int a, int b) {
    return a % b == 0;
};

static int divide(int a, int b) {
    return a / b;
};

static uintptr_t
solve_kenken(struct thread_pool *pool, FILE *inputfile)
{
    char op;
    int _rc = fscanf(inputfile, "%d %d %d %c\n", &n, &m, &t, &op);
    if (_rc != 4)
        abort();
    for (int i = 0; i < m; i++) {
        _rc = fscanf(inputfile, "%d %d", &rc[i][0], &rc[i][1]);
        if (_rc != 2)
            abort();
    }

    uintptr_t answer = 0;
    if (op == '-') {
        for (int a = 1; a <= n; a++)
            for (int b = 1; b <= n; b++)
                if (a != b && abs(a - b) == t)
                    answer += 1;
    } else if (op == '/') {
        for (int a = 1; a <= n; a++)
            for (int b = 1; b <= n; b++)
                if (a != b && ((a % b == 0 && a/b == t) || (b % a == 0 && b/a == t)))
                    answer += 1;
    } else {
        minc = n;
        minr = n;
        maxc = 1;
        maxr = 1;

        for (int i = 0; i < m; i++) {
            minc = min(minc, rc[i][1]);
            maxc = max(maxc, rc[i][1]);
            minr = min(minr, rc[i][0]);
            maxr = max(maxr, rc[i][0]);
        }

        struct BacktrackingTask task = {
            .target = t,
            .i = 0,
            .colused = { 0 },
            .rowused = { 0 },
            .depth = 0
        };
        if (op == '+') {
            task.canopfun = cansub;
            task.opfun = sub;
            task.unit = 0;
        } else {
            task.canopfun = candivide;
            task.opfun = divide;
            task.unit = 1;
        }
        struct future* fut = thread_pool_submit(pool, backtrack, &task);
        answer = (uintptr_t) future_get(fut);
        future_free(fut);
    }
    return answer;
}

static void
benchmark(char **testcases, int level_max, int threads)
{
    struct thread_pool *pool = thread_pool_new(threads);
    int testcase_count = 0;
    for (char **p = testcases; *p; p++) {
        printf("Reading input from %s.in\n", *p);
        testcase_count++;
    }

    FILE *inputfiles[testcase_count];
    uintptr_t expected[testcase_count];
    for (int i = 0; i < testcase_count; i++) {
        char buf[PATH_MAX];
        snprintf(buf, sizeof buf, "%s.in", testcases[i]);
        inputfiles[i] = fopen(buf, "r");
        if (inputfiles[i] == NULL) {
            perror(buf);
            abort();
        }
    
        snprintf(buf, sizeof buf, "%s.ans", testcases[i]);
        FILE *answerfile = fopen(buf, "r");
        int r = fscanf(answerfile, "%ld\n", expected+i);
        if (r != 1)
            abort();
        fclose(answerfile);
    }

    struct benchmark_data *bdata = start_benchmark();

    for (int i = 0; i < testcase_count; i++) {
        uintptr_t actual = solve_kenken(pool, inputfiles[i]);

        if (expected[i] != actual) {
            fprintf(stderr, "Wrong answer on %s. Expected %ld but obtained %ld\n",
                testcases[i], expected[i], actual);
            abort();
        }
    }

    stop_benchmark(bdata);
    thread_pool_shutdown_and_destroy(pool);
    report_benchmark_results(bdata);

    printf("Solution ok.\n");
}


static void usage(char *av0, int depth, int nthreads) {
    fprintf(stderr, "Usage: %s [-d <n>] [-n <n>] path/to/test/case+\n"
                    " -d        maximum recursion depth, default %d\n"
                    " -n        number of threads in pool, default %d\n"
                    "path/to/test/case - basepaths of one or more test cases\n"
                    , av0, depth, nthreads);
    abort();
}

int main(int ac, char** av) 
{
    int threads = 4;
    int c;
    while ((c = getopt(ac, av, "d:n:h")) != EOF) {
        switch (c) {
        case 'd':
            max_parallel_depth = atoi(optarg);
            break;
        case 'n':
            threads = atoi(optarg);
            break;
        case 'h':
            usage(av[0], max_parallel_depth, threads);
        }
    }

    char **tests = av + optind;
    char *defaulttests[] = {
        "kenken/004",
        "kenken/058",
        "kenken/059",
        "kenken/060",
        "kenken/061",
        "kenken/062",
        "kenken/063",
        NULL
    };
    if (*tests == NULL) {
        tests = defaulttests;
    }

    benchmark(tests, max_parallel_depth, threads);
    return 0;
}
