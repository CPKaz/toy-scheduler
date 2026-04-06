from scheduler import Worker, Task, Scheduler, AgingWorker
import numpy as np
import threading
import time
from collections import Counter
from typing import List

arrs = [np.random.randint(1, 101, size=10) for i in range(10)]

chars = np.array(list("abc"))
strs = ["".join(np.random.choice(chars, size=30)) for j in range(10)]


def sortNums(nums: List[int]):
    delay = np.random.randint(0, 11) / 20
    time.sleep(delay)
    return sorted(nums)


def getCounts(s: str):
    delay = np.random.randint(0, 11) / 20
    time.sleep(delay)
    return Counter(s)


tasks = [
    Task(
        sortNums,
        fnArgs={"nums": arrs[i]},
        affinities=["sorting"],
        priority=np.random.randint(0, 3),
    )
    for i in range(10)
] + [
    Task(
        getCounts,
        fnArgs={"s": strs[i]},
        affinities=["counting"],
        priority=np.random.randint(0, 3),
    )
    for i in range(10)
]

workers = [
    Worker(affinities=["counting"]),
    Worker(affinities=["sorting"]),
    Worker(affinities=["sorting", "counting"]),
]

s = Scheduler()

backgroundWorkers = [AgingWorker()]


tasks[1].prereqs += [tasks[2].id, tasks[3].id]
for i in range(3, 10):
    tasks[i].prereqs.append(tasks[i - 1].id)
for t in tasks:
    s.addTask(t)
for w in workers:
    s.addWorker(w)
for b in backgroundWorkers:
    s.addBackgroundWorker(b)
scheduler_thread = threading.Thread(target=s.start)
scheduler_thread.start()
for b in s.backgroundWorkers:
    threading.Thread(target=b.start).start()
time.sleep(5)
s.stop()
