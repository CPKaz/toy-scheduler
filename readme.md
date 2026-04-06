A toy scheduler for practice
features include:
A scheduler class that prioritizes tasks based on dependent tasks, time in queue, and user-defined priority
A task class
A worker class
A background worker class that reprioritizes tasks that have been in the queue a certain amount of time

TODO
worker / task affinity
task failure and exponential backoff
scheduler requeueing tasks
worker failure
worker failure detection
scheduler spinning up workers on failure