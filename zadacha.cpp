#include <iostream>
#include <vector>
#include <thread>
#include <queue>
#include <mutex>
#include <condition_variable>
#include <atomic>
#include <random>
#include <numeric>
#include <execution>
#include <fstream>

using namespace std;

struct Data
{
    int id;
    double value;
};

class ThreadSafeQueue
{
    queue<Data> q;
    mutex m;
    condition_variable cv;

public:
    void push(Data d)
    {
        {
            lock_guard<mutex> lock(m);
            q.push(d);
        }
        cv.notify_one();
    }

    Data pop()
    {
        unique_lock<mutex> lock(m);

        cv.wait(lock, [&]()
            {
                return !q.empty();
            });

        Data d = q.front();
        q.pop();

        return d;
    }

    bool empty()
    {
        lock_guard<mutex> lock(m);
        return q.empty();
    }
};

ThreadSafeQueue inputQueue;
ThreadSafeQueue workQueue;

atomic<int> processed = 0;

vector<double> globalResults;
mutex resultMutex;

thread_local vector<double> localBuffer;

void sensor(int id)
{
    random_device rd;
    mt19937 gen(rd());
    uniform_real_distribution<> dist(0, 100);

    for (int i = 0; i < 200; i++)
    {
        inputQueue.push({ id, dist(gen) });
        this_thread::yield();
    }
}

void dispatcher()
{
    while (true)
    {
        if (inputQueue.empty())
            continue;

        Data d = inputQueue.pop();
        workQueue.push(d);
    }
}

void worker()
{
    vector<double> buffer;

    while (true)
    {
        Data d = workQueue.pop();

        buffer.push_back(d.value);
        localBuffer.push_back(d.value);

        processed++;

        if (buffer.size() >= 50)
        {
            vector<double> sorted = buffer;

            sort(execution::par, sorted.begin(), sorted.end());

            double sum = reduce(execution::par, sorted.begin(), sorted.end(), 0.0);

            vector<double> scan(sorted.size());
            inclusive_scan(execution::par, sorted.begin(), sorted.end(), scan.begin());

            {
                lock_guard<mutex> lock(resultMutex);
                globalResults.push_back(sum);
            }

            buffer.clear();
        }
    }
}

void aggregator()
{
    while (true)
    {
        this_thread::sleep_for(chrono::milliseconds(500));

        lock_guard<mutex> lock(resultMutex);

        double total = reduce(globalResults.begin(), globalResults.end(), 0.0);

        cout << "Processed: " << processed << " Total: " << total << endl;
    }
}

int main()
{
    vector<thread> sensors;

    for (int i = 0; i < 10; i++)
        sensors.emplace_back(sensor, i);

    thread d(dispatcher);

    vector<thread> workers;

    for (int i = 0; i < 4; i++)
        workers.emplace_back(worker);

    thread agg(aggregator);

    for (auto& t : sensors)
        t.detach();

    d.detach();
    agg.detach();

    for (auto& t : workers)
        t.detach();

    this_thread::sleep_for(chrono::seconds(10));

    return 0;
}