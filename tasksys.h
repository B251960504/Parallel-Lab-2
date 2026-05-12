#ifndef _TASKSYS_H
#define _TASKSYS_H

#include "itasksys.h"
#include <thread>
#include <vector>
#include <mutex>
#include <condition_variable>
#include <atomic>
#include <queue>
#include <map>

class TaskSystemSerial : public ITaskSystem {
public:
    TaskSystemSerial(int num_threads);
    ~TaskSystemSerial();
    const char *name();
    void run(IRunnable *runnable, int num_total_tasks);
    TaskID runAsyncWithDeps(IRunnable *runnable, int num_total_tasks, const std::vector<TaskID> &deps);
    void sync();
};

class TaskSystemParallelSpawn : public ITaskSystem {
    int m_num_threads;
public:
    TaskSystemParallelSpawn(int num_threads);
    ~TaskSystemParallelSpawn();
    const char *name();
    void run(IRunnable *runnable, int num_total_tasks);
    TaskID runAsyncWithDeps(IRunnable *runnable, int num_total_tasks, const std::vector<TaskID> &deps);
    void sync();
};

class TaskSystemParallelThreadPoolSpinning : public ITaskSystem {
    int m_num_threads;
    std::vector<std::thread> m_threads;
    std::mutex m_mutex;
    std::atomic<bool> m_killed;

    IRunnable* m_runnable;
    int m_num_total_tasks;
    int m_current_task;
    int m_completed_tasks;

    void workerThread();
public:
    TaskSystemParallelThreadPoolSpinning(int num_threads);
    ~TaskSystemParallelThreadPoolSpinning();
    const char *name();
    void run(IRunnable *runnable, int num_total_tasks);
    TaskID runAsyncWithDeps(IRunnable *runnable, int num_total_tasks, const std::vector<TaskID> &deps);
    void sync();
};

class TaskSystemParallelThreadPoolSleeping : public ITaskSystem {
    struct BulkTask {
        IRunnable* runnable;
        int num_total_tasks;
        int current_task;
        int completed_tasks;
        int uncompleted_deps;
    };

    int m_num_threads;
    std::vector<std::thread> m_threads;
    std::mutex m_mutex;
    std::condition_variable m_cv_worker;
    std::condition_variable m_cv_master;
    bool m_killed;

    TaskID m_next_task_id;
    std::map<TaskID, BulkTask> m_tasks;
    std::map<TaskID, std::vector<TaskID>> m_dependents;
    std::queue<TaskID> m_ready_queue;

    int m_total_bulk_tasks;
    int m_completed_bulk_tasks;

    void workerThread();
public:
    TaskSystemParallelThreadPoolSleeping(int num_threads);
    ~TaskSystemParallelThreadPoolSleeping();
    const char *name();
    void run(IRunnable *runnable, int num_total_tasks);
    TaskID runAsyncWithDeps(IRunnable *runnable, int num_total_tasks, const std::vector<TaskID> &deps);
    void sync();
};

#endif