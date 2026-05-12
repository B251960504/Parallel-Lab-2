#include "tasksys.h"
#include <algorithm>

IRunnable::~IRunnable() {}

ITaskSystem::ITaskSystem(int num_threads) {}
ITaskSystem::~ITaskSystem() {}

/* ================================================================
 * Serial task system implementation
 * ================================================================ */
const char *TaskSystemSerial::name() { return "Serial"; }
TaskSystemSerial::TaskSystemSerial(int num_threads) : ITaskSystem(num_threads) {}
TaskSystemSerial::~TaskSystemSerial() {}
void TaskSystemSerial::run(IRunnable *runnable, int num_total_tasks) {
    for (int i = 0; i < num_total_tasks; i++) runnable->runTask(i, num_total_tasks);
}
TaskID TaskSystemSerial::runAsyncWithDeps(IRunnable *runnable, int num_total_tasks, const std::vector<TaskID> &deps) { return 0; }
void TaskSystemSerial::sync() { return; }

/* ================================================================
 * Parallel Task System (Spawn)
 * ================================================================ */
const char *TaskSystemParallelSpawn::name() { return "Parallel + Always Spawn"; }
TaskSystemParallelSpawn::TaskSystemParallelSpawn(int num_threads) : ITaskSystem(num_threads), m_num_threads(num_threads) {}
TaskSystemParallelSpawn::~TaskSystemParallelSpawn() {}

void TaskSystemParallelSpawn::run(IRunnable *runnable, int num_total_tasks) {
    std::vector<std::thread> threads;
    int chunk = (num_total_tasks + m_num_threads - 1) / m_num_threads;

    for (int i = 0; i < m_num_threads; ++i) {
        threads.emplace_back([i, chunk, runnable, num_total_tasks]() {
            int start = i * chunk;
            int end = std::min(start + chunk, num_total_tasks);
            for (int j = start; j < end; ++j) {
                runnable->runTask(j, num_total_tasks);
            }
        });
    }
    for (auto& t : threads) t.join();
}
TaskID TaskSystemParallelSpawn::runAsyncWithDeps(IRunnable *runnable, int num_total_tasks, const std::vector<TaskID> &deps) { return 0; }
void TaskSystemParallelSpawn::sync() { return; }

/* ================================================================
 * Parallel Thread Pool Spinning Task System
 * ================================================================ */
const char *TaskSystemParallelThreadPoolSpinning::name() { return "Parallel + Thread Pool + Spin"; }
TaskSystemParallelThreadPoolSpinning::TaskSystemParallelThreadPoolSpinning(int num_threads) 
    : ITaskSystem(num_threads), m_num_threads(num_threads), m_killed(false), 
      m_runnable(nullptr), m_num_total_tasks(0), m_current_task(0), m_completed_tasks(0) {
    for (int i = 0; i < m_num_threads; ++i) {
        m_threads.emplace_back(&TaskSystemParallelThreadPoolSpinning::workerThread, this);
    }
}

TaskSystemParallelThreadPoolSpinning::~TaskSystemParallelThreadPoolSpinning() {
    m_killed = true;
    for (auto& t : m_threads) t.join();
}

void TaskSystemParallelThreadPoolSpinning::run(IRunnable *runnable, int num_total_tasks) {
    m_mutex.lock();
    m_runnable = runnable;
    m_num_total_tasks = num_total_tasks;
    m_current_task = 0;
    m_completed_tasks = 0;
    m_mutex.unlock();

    while (true) {
        m_mutex.lock();
        if (m_completed_tasks == num_total_tasks) {
            m_mutex.unlock();
            break;
        }
        m_mutex.unlock();
    }
}

void TaskSystemParallelThreadPoolSpinning::workerThread() {
    while (!m_killed) {
        int task_id = -1;
        int total_tasks = 0;
        IRunnable* runnable = nullptr;

        m_mutex.lock();
        if (m_current_task < m_num_total_tasks) {
            task_id = m_current_task++;
            total_tasks = m_num_total_tasks;
            runnable = m_runnable;
        }
        m_mutex.unlock();

        if (task_id != -1 && runnable != nullptr) {
            runnable->runTask(task_id, total_tasks);
            m_mutex.lock();
            m_completed_tasks++;
            m_mutex.unlock();
        }
    }
}
TaskID TaskSystemParallelThreadPoolSpinning::runAsyncWithDeps(IRunnable *runnable, int num_total_tasks, const std::vector<TaskID> &deps) { return 0; }
void TaskSystemParallelThreadPoolSpinning::sync() { return; }

/* ================================================================
 * Parallel Thread Pool Sleeping Task System (Part II included)
 * ================================================================ */
const char *TaskSystemParallelThreadPoolSleeping::name() { return "Parallel + Thread Pool + Sleep"; }
TaskSystemParallelThreadPoolSleeping::TaskSystemParallelThreadPoolSleeping(int num_threads) 
    : ITaskSystem(num_threads), m_num_threads(num_threads), m_killed(false), 
      m_next_task_id(0), m_total_bulk_tasks(0), m_completed_bulk_tasks(0) {
    for (int i = 0; i < m_num_threads; ++i) {
        m_threads.emplace_back(&TaskSystemParallelThreadPoolSleeping::workerThread, this);
    }
}

TaskSystemParallelThreadPoolSleeping::~TaskSystemParallelThreadPoolSleeping() {
    {
        std::unique_lock<std::mutex> lock(m_mutex);
        m_killed = true;
    }
    m_cv_worker.notify_all();
    for (auto& t : m_threads) t.join();
}

void TaskSystemParallelThreadPoolSleeping::run(IRunnable *runnable, int num_total_tasks) {
    std::vector<TaskID> deps;
    runAsyncWithDeps(runnable, num_total_tasks, deps);
    sync();
}

TaskID TaskSystemParallelThreadPoolSleeping::runAsyncWithDeps(IRunnable *runnable, int num_total_tasks, const std::vector<TaskID> &deps) {
    std::unique_lock<std::mutex> lock(m_mutex);
    TaskID id = m_next_task_id++;
    
    m_tasks[id] = {runnable, num_total_tasks, 0, 0, 0};
    m_total_bulk_tasks++;

    int unresolved_deps = 0;
    for (TaskID dep_id : deps) {
        if (m_tasks.find(dep_id) != m_tasks.end() && m_tasks[dep_id].completed_tasks < m_tasks[dep_id].num_total_tasks) {
            unresolved_deps++;
            m_dependents[dep_id].push_back(id);
        }
    }

    m_tasks[id].uncompleted_deps = unresolved_deps;

    if (unresolved_deps == 0) {
        m_ready_queue.push(id);
        m_cv_worker.notify_all();
    }
    return id;
}

void TaskSystemParallelThreadPoolSleeping::sync() {
    std::unique_lock<std::mutex> lock(m_mutex);
    m_cv_master.wait(lock, [this]() {
        return m_total_bulk_tasks == m_completed_bulk_tasks;
    });
}

void TaskSystemParallelThreadPoolSleeping::workerThread() {
    while (true) {
        std::unique_lock<std::mutex> lock(m_mutex);
        m_cv_worker.wait(lock, [this]() {
            return m_killed || !m_ready_queue.empty();
        });

        if (m_killed && m_ready_queue.empty()) break;

        TaskID current_id = m_ready_queue.front();
        auto& bt = m_tasks[current_id];

        // Ажил хоосон үед шууд алгасах
        if (bt.num_total_tasks == 0) {
            m_ready_queue.pop();
            m_completed_bulk_tasks++;
            for (TaskID dependent : m_dependents[current_id]) {
                m_tasks[dependent].uncompleted_deps--;
                if (m_tasks[dependent].uncompleted_deps == 0) {
                    m_ready_queue.push(dependent);
                    m_cv_worker.notify_all();
                }
            }
            if (m_completed_bulk_tasks == m_total_bulk_tasks) m_cv_master.notify_all();
            continue;
        }

        int task_idx = bt.current_task++;
        int total_tasks = bt.num_total_tasks;
        IRunnable* runnable = bt.runnable;

        if (bt.current_task == bt.num_total_tasks) {
            m_ready_queue.pop();
        }

        lock.unlock();

        runnable->runTask(task_idx, total_tasks);

        lock.lock();
        bt.completed_tasks++;
        if (bt.completed_tasks == bt.num_total_tasks) {
            m_completed_bulk_tasks++;
            
            for (TaskID dependent : m_dependents[current_id]) {
                m_tasks[dependent].uncompleted_deps--;
                if (m_tasks[dependent].uncompleted_deps == 0) {
                    m_ready_queue.push(dependent);
                    m_cv_worker.notify_all();
                }
            }
            if (m_completed_bulk_tasks == m_total_bulk_tasks) {
                m_cv_master.notify_all();
            }
        }
    }
}