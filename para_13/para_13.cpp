
#include <iostream>
#include <thread>
#include <mutex>
#include <queue>
#include <future>
#include <string>
#include <sstream>
#include <fstream>
#include <iomanip>
#include <condition_variable>

using namespace std;

//task1
template<typename T>
class SafeQueue {
    queue<T> q;
    mutex m;
    condition_variable cv;
    bool finished = false;
public:
    void push(T value) {
        lock_guard<mutex> lock(m);
        q.push(move(value));
        cv.notify_one();
    }

    bool pop(T& value) {
        unique_lock<mutex> lock(m);
        cv.wait(lock, [&] { return !q.empty() || finished; });
        if (q.empty()) {
            return false;
        }
        value = move(q.front());
        q.pop();
        return true;
    }

    void setFinished() {
        lock_guard<mutex> lock(m);
        finished = true;
        cv.notify_all();
    }
};

struct Record {
    string source;
    string data;
};

void sensorCSV(SafeQueue<Record>& q) {
    for (int i = 1; i <= 3; i++) {
        q.push({ "CSV", "temp=" + to_string(20 + i) });
        cout << "[CSV] added temp = " << 20 + i << endl;
        this_thread::sleep_for(chrono::milliseconds(200));
    }
}

void sensorJSON(SafeQueue<Record>& q) {
    for (int i = 1; i <= 3; i++) {
        q.push({ "JSON", "{\"val\":" + to_string(i) + "}" });
        cout << "[JSON] added val=" << i << endl;
        this_thread::sleep_for(chrono::milliseconds(250));
    }
}

bool checkQuality(const Record& r) {
    this_thread::sleep_for(chrono::milliseconds(100));
    return !r.data.empty();
}

void aggregator(SafeQueue<Record>& q) {
    Record rec;
    while (q.pop(rec)) {
        auto fut = async(launch::async, checkQuality, rec);
        bool ok = fut.get();
        cout << "Processed " << rec.source << ": " << rec.data << " -> " << (ok ? "OK" : "BAD") << endl;
    }
    cout << "\nAggregator finished\n";
}

//task9
struct Operation {
    string date;
    string description;
    double amount;
};

vector<string> sharedBuffer;
mutex bufferMutex;
bool doneReading = false;

void readerThread() {
    vector<string> mockFile = {
        "2025-11-01;Salary;15000.50",
        "2025-11-02;Coffee;-85.75",
        "2025-11-03;Groceries;-642.30",
        "2025-11-04;INVALID_LINE",
        "2025-11-05;Bonus;2500",
        "BAD_DATE;Snacks;-120.5"
    };

    for (auto& line : mockFile) {
        {
            lock_guard<mutex> lock(bufferMutex);
            sharedBuffer.push_back(line);
        }
        this_thread::sleep_for(chrono::milliseconds(100));
    }

    {
        lock_guard<mutex> lock(bufferMutex);
        doneReading = true;
    }
}

pair<bool, Operation> parseLine(const string& line) {
    Operation op;
    stringstream ss(line);
    string token;
    vector<string> parts;

    while (getline(ss, token, ';')) parts.push_back(token);
    if (parts.size() != 3) {
        return { false, {} };
    }

    if (parts[0].size() != 10 || parts[0][4] != '-' || parts[0][7] != '-') {
        return { false, {} };
    }

    try {
        op.date = parts[0];
        op.description = parts[1];
        op.amount = stod(parts[2]);
    }
    catch (...) {
        return { false, {} };
    }

    return { true, op };
}


int main()
{
     
    cout << "Task 1" << endl;

    SafeQueue<Record> queue;

    thread t1(sensorCSV, ref(queue));
    thread t2(sensorJSON, ref(queue));
    thread t3(aggregator, ref(queue));

    t1.join();
    t2.join();

    queue.setFinished(); 
    t3.join();

    cout << "\nFusion complete" << endl;

    cout << "Task 9" << endl;

    vector<future<pair<bool, Operation>>> futures;
    vector<Operation> operations;
    double totalIncome = 0.0, totalExpense = 0.0;
    int successCount = 0, failCount = 0;

    thread reader(readerThread);

    while (true) {
        string line;
        {
            lock_guard<mutex> lock(bufferMutex);
            if (!sharedBuffer.empty()) {
                line = sharedBuffer.back();
                sharedBuffer.pop_back();
            }
            else if (doneReading) {
                break;
            }
        }

        if (!line.empty()) {
            futures.push_back(async(launch::async, [line]() {
                return parseLine(line);
                }));
        }
        else {
            this_thread::sleep_for(chrono::milliseconds(50));
        }
    }

    reader.join();

    for (auto& f : futures) {
        auto result = f.get();
        bool ok = result.first;
        Operation op = result.second;

        if (ok) {
            successCount++;
            operations.push_back(op);
            if (op.amount > 0)
                totalIncome += op.amount;
            else
                totalExpense += op.amount;
        }
        else {
            failCount++;
        }
    }

    cout << " Import completed \n";
    cout << "Successfully processed: " << successCount << "\n";
    cout << "Format errors: " << failCount << "\n\n";

    cout << " Operations \n";
    for (auto& op : operations) {
        cout << left << setw(12) << op.date
            << setw(15) << op.description
            << setw(10) << fixed << setprecision(2) << op.amount << " UAH\n";
    }

    cout << "\n Results \n";
    cout << "Total income:   " << fixed << setprecision(2) << totalIncome << " UAH\n";
    cout << "Total expenses: " << totalExpense << " UAH\n";
    cout << "Balance:           " << (totalIncome + totalExpense) << " UAH\n";
}
