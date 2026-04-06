from sortedcontainers import SortedList
import threading
import time
from collections import defaultdict
from collections.abc import Callable
from typing import List
from datetime import datetime, timedelta
from abc import ABC, abstractmethod

taskCounter = 0
workerCounter = 0
backgroundWorkerCount = 0


class Task:
    def __init__(
        self,
        fn: Callable,
        fnArgs: dict = None,
        affinities: List[str] = None,
        prereqs: List[str] = None,
        priority: int = -float("inf"),
    ):
        global taskCounter
        self.id = "Task_" + str(taskCounter)
        taskCounter += 1
        self._fn = fn
        self._fnArgs = fnArgs or {}
        self.affinities = affinities or []
        self.priority = priority
        self.prereqs = prereqs or []

    def doTask(self):
        return self._fn(**self._fnArgs)

    def cancelTask(self):
        pass

    def __eq__(self, other):
        return self.id == other.id

    def __lt__(self, other):
        return self.priority < other.priority

    def __repr__(self):
        return f"Task({self.id}, priority={self.priority}, prereqs={self.prereqs})"


class Worker:
    def __init__(self, affinities: List[str] = []):
        global workerCounter
        self.id = "Worker_" + str(workerCounter)
        workerCounter += 1
        self.affinities = affinities
        self.free = True

    def doTask(self, t: Task, onComplete: Callable = None):
        start = datetime.now()
        print(self, t, " start time: ", start)
        result = t.doTask()
        self.free = True
        if onComplete:
            print(self, t, " time to execute: ", datetime.now() - start)
            onComplete(None, t)
        return result

    def __repr__(self):
        return f"Worker({self.id}, affinities={self.affinities}, free={self.free})"


class BackgroundWorker(ABC):
    def __init__(self):
        self.running = False

    @abstractmethod
    def start(self):
        pass

    @abstractmethod
    def stop(self):
        self.running = False


class AgingWorker(BackgroundWorker):
    def __init__(
        self,
        pollingIntervalMilliseconds: int = 100,
        priorityRefreshThreshholdMilliseconds: int = 200,
        boostFunction: Callable = None,
    ):
        super().__init__()
        global backgroundWorkerCount
        self.id = "BackgroundWorker_" + str(backgroundWorkerCount)
        backgroundWorkerCount += 1
        self.pollingIntervalMilliseconds = pollingIntervalMilliseconds
        self.priorityRefreshThreshholdMilliseconds = (
            priorityRefreshThreshholdMilliseconds
        )
        self.boostFunction = boostFunction or (
            lambda task: (
                task.priority
                + int((datetime.now() - task.priorityUpdated).total_seconds())
            )
        )
        self.running = False

    def start(self):
        self.running = True
        while self.running:
            self.age()
            time.sleep(self.pollingIntervalMilliseconds // 1000)

    def age(self):
        timeCutoff = datetime.now() - timedelta(
            milliseconds=self.priorityRefreshThreshholdMilliseconds
        )
        with self.lock:
            staleTasks = [t for t in self.queue if t.priorityUpdated <= timeCutoff]
            for t in staleTasks:
                print("XXXX", t, "XXXXXX")
                print("YYYY", self.queue, "YYYYY")
                self.queue.remove(t)
                old = t.priority
                t.priority = self.boostFunction(t)
                t.priorityUpdated = datetime.now()
                print(f"{t.id} boosted {old} → {t.priority}")
                self.queue.add(t)

    def stop(self):
        self.running = False


class Scheduler:
    def __init__(self):
        self.readyTasks = SortedList(key=lambda t: (t.priority, t.id))
        self.blockedTasks = dict()
        self.workers = []
        self.backgroundWorkers = []
        self.completedTasks = set()
        self.running = False
        self.lock = threading.Lock()
        self.dependencyCountMap = defaultdict(int)
        self.dependencyMap = defaultdict(list)

    def addWorker(self, w: Worker):
        self.workers.append(w)

    def releaseWorker(self, w: Worker):
        self.workers.remove(w)

    def addBackgroundWorker(self, w):
        w.lock = self.lock
        w.queue = self.readyTasks
        self.backgroundWorkers.append(w)

    def releaseBackgroundWorker(self, w):
        w.lock = None
        w.queue = None
        self.backgroundWorkers.remove(w)

    def schedulerOnComplete(self, w: Worker = None, t: Task = None, r=None):
        with self.lock:
            self.completedTasks.add(t.id)
            for d in self.dependencyMap[t.id]:
                self.dependencyCountMap[d] -= 1
                if self.dependencyCountMap[d] == 0:
                    self.readyTasks.add(self.blockedTasks[d])
                    self.blockedTasks.pop(d)

    def addTask(self, t: Task):
        t.priorityUpdated = datetime.now()
        if len(t.prereqs) > 0:
            self.blockedTasks[t.id] = t
            self.dependencyCountMap[t.id] = len(
                [x for x in t.prereqs if x not in self.completedTasks]
            )
            for p in t.prereqs:
                self.dependencyMap[p].append(t.id)
        else:
            self.readyTasks.add(t)

    def start(self):
        self.printState()
        self.running = True
        while self.running:
            with self.lock:
                task = None
                #TODO implement affinities
                w = next((w for w in self.workers if w.free), None)
                if w and len(self.readyTasks):
                    task = self.readyTasks.pop()
                    w.free = False
            if task and w:
                threading.Thread(
                    target=w.doTask,
                    args=(
                        task,
                        self.schedulerOnComplete,
                    ),
                ).start()
            else:
                time.sleep(0.1)

    def stop(self):
        self.running = False
        for bw in self.backgroundWorkers:
            bw.stop()
        print("Number of tasks complete: ", len(self.completedTasks))

    def printState(self):
        print("=== READY ===")
        for t in sorted(self.readyTasks):
            print(" ", t)
        print("=== BLOCKED ===")
        for t in self.blockedTasks.values():
            print(" ", t, f"waiting on {self.dependencyCountMap[t.id]}")
        print("=== DEPENDENCY MAP ===")
        for k, v in self.dependencyMap.items():
            print(f"  {k} → {v}")
        print("=== COMPLETED ===")
        print(" ", self.completedTasks)
