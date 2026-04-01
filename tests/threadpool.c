//This file will contain the structure for the threadpool.c that we need to implement
//including all 5 of the stages

//Authors: aj1640, kylorc0624
//CS 3214 Fall 2026

#include <stdlib.h>
#include <pthread.h>
#include <stdio.h>
#include "threadpool.h"
#include "list.h"
#include <stdbool.h>

//FAll 2026
//CS 3214
//Authors: aj1640, kylorc0624
//Project 2

//We define a per worker struct that will represent a worker thread and its local queue
//it will also contain a pointer to the overall pool to access global queues and fields
struct per_worker {
    struct thread_pool *overallPool; //Points back to the pool overall structure
    struct list localQueue; //The local queue of the worker thread
    pthread_t threadID; //The thread ID of the worker thread
    pthread_mutex_t lockingWorker; //Protects the worker in the queue
};

//First we need to define the structs and functions 
//that the thread pool should have access 
struct thread_pool {

    struct per_worker *workers; //Stores the worker threads in an array to loop through and access them
    int totalThreads; //Total threads counted
    int idleWorkers; //Count the total number of workers that are idle in queue
    pthread_mutex_t mutexThread;
    //Represents the locking mutex of the threads
    pthread_cond_t waitThread; //This represents the condition variable 
    //of the thread which will wait for the specific condition result
    bool verifyShutdown; //Flag to verify that the shut down occured properly

    struct list globalList; //Represents the global list of all the threads
    //currently within
};

//Tracking state for when its in queue, in progress, and done
enum track_status {
    inQueue, 
    inProgress, 
    isDone,
};

//Need to define the struct for the future and all its proper fields 
//basically it should be able to hold everything about the task, like 
//running state, etc
struct future {

    fork_join_task_t futureExec; //pointer for the function to exec
    void * dataPassed; //Represents the data to pass through
    void * dataReturn; //Represents what it returns

    pthread_mutex_t *overallWorker; //The set worker that will be used for protection later
    pthread_cond_t waitConditional; //Like in thread pool except it used to wait
    //except operates based on the conditional state
    struct thread_pool *overallPool; //Points back to the pool overall structure
    struct list_elem allElements; //All the elements of the lists
    enum track_status currentStatus; //Will update the status of the track
};

//Decleare the use of a thread local storage that we can use to begin tracking
//and implementing the idea of dividing the tasks amongest the thread i.e picking
//up the slack basically
//Pointer will also now allow a thread a way to access its local queu on top of the identity check
static __thread struct per_worker *currWorker = NULL; //Highlights difference between the external 
//threads and the already working threads

//This function should represent the sleeping aspect, more specifically its
//tied to how the threads are interacting through its conditional variable
static void *measurement_thread(void *argThread)
{
    //First we want the thread arg to be able to access the entire thread pool
    //along with locking the mutex
    currWorker = (struct per_worker *)argThread; //To ensure it can call the future_get method
    struct thread_pool *castPool = currWorker->overallPool; //To ensure it can call the future_get method
    //by getting the pool from the worker

    //We need to loop through and ensure that
    //the thread was properly shutdown from the lock, if not then we highlight
    //the condition variable to catch with the sleep

    //First we will attempt to loop through a certain number of times before giving up
    //(we are making this change to address the fib_test and simpson tests that are breaking)
    while (true)
    {
        //This variable represents the current task that the thread is working on
        struct future *currTask = NULL; 

        //Make sure that each iteration of the worker is locked
        pthread_mutex_lock(&castPool -> mutexThread);

        //Checks if the queue isn't empty/tasks still exist
        if (!list_empty(&castPool->globalList)) {

            //Pops the front of the queue and gets the future that is tied to it
            //Uses the pointer to get the future
            struct list_elem *currElt = list_pop_front(&castPool->globalList);
            currTask = list_entry(currElt, struct future, allElements);
            //Marked with in progress now
            currTask -> currentStatus = inProgress;

            //After that we need to run the task with no lock and then mark with the task being done, basically we are combining
            //the implementation of the inProgress and isDone check into one for the shared tasks
            pthread_mutex_unlock(&castPool -> mutexThread);

            //Runs the task and updates the return data based on the function pointer and the data passed
            currTask->dataReturn = currTask->futureExec(castPool, currTask->dataPassed);

            //Once the task is finished, lock the task of the worker
            pthread_mutex_lock(currTask -> overallWorker);

            //We set the status of the current task to done
            //Then we broadcast to any threads that are waiting on the conditional that the task is done
            //This will wake up the future_get() waiters
            currTask->currentStatus = isDone;
            pthread_cond_signal(&currTask->waitConditional);

            //Now instead of relooping until break condition is met we instead unlock the mutex
            //as that task is done due to the stealing being pushed through
            pthread_mutex_unlock(currTask -> overallWorker);
            continue;
        }

        //If the queue is empty, we want to check if there are any tasks in the local queues of the other threads
        //Now we relase the locked pool (instead we are only going to attempt a number of times before going back to sleep to avoid keeping cpus running)
        pthread_mutex_unlock(&castPool -> mutexThread);

        //In order to catch the fib and simp tests we want to change the implementation to have a delay a bit and not sleep immediately if there
        //was not to steal. For that we need to incase the entire thing with a loop sequence so that the tasks created have time
        bool sleepingStatus = false;
        for (int value = 0; value < 500 && !sleepingStatus; value++) //value of 500 was experimented with and found to be the best in lowest times
        {
            //Loop through the other threads to find a task to steal from the other woerks
            for (int i = 0; i < castPool->totalThreads; i++) {

                //Set a pointer to the current thread we are trying to steal from
                struct per_worker *stolen = &castPool->workers[i];
                if (stolen == currWorker)
                {
                    continue;
                }
                pthread_mutex_lock(&stolen -> lockingWorker); //Get the lock of the current thread stolen

                //Ensure the list isn't empty and that we aren't trying to steal from the workers own local 
                if (!list_empty(&stolen->localQueue)) {

                    //Gets the task from the front the local queue from the thread we are
                    //stealing from and updates the current task
                    struct list_elem *stolenElt = list_pop_front(&stolen->localQueue);
                    currTask = list_entry(stolenElt, struct future, allElements);

                    currTask -> currentStatus = inProgress;     //Mark the stolen locked as the next in progress
                    pthread_mutex_unlock(&stolen -> lockingWorker); //And unlock
                    sleepingStatus = true;
                    break; // Exit the loop after stealing a task
                }      
                pthread_mutex_unlock(&stolen -> lockingWorker);
            }
        }

        //This follow the same idea except we are running tasks that were stolen specifically
        if (sleepingStatus) {
            //Runs the task and updates the return data based on the function pointer and the data passed
            currTask->dataReturn = currTask->futureExec(castPool, currTask->dataPassed);

            //Once the task is finished, lock the task of the worker
            pthread_mutex_lock(currTask -> overallWorker);

            //We set the status of the current task to done
            //Then we broadcast to any threads that are waiting on the conditional that the task is done
            //This will wake up the future_get() waiters
            currTask->currentStatus = isDone;
            pthread_cond_signal(&currTask->waitConditional);

            //Now instead of relooping until break condition is met we instead unlock the mutex
            //as that task is done due to the stealing being pushed through
            pthread_mutex_unlock(currTask -> overallWorker);
            continue;
        }

        //If neither the conditionals above are met
        //we wait on conditional variable to go back to sleep until the next signal is sent
        else {

            pthread_mutex_lock(&castPool->mutexThread);

            //Conditional check
            //If the shutdown flag is set to true
            //break out of the loop and end the thread
            if (castPool->verifyShutdown) {
                break;
            }

            //Updating another check in order to address the fib_test hanging and simp timing, by checking across
            //the entire queues to ensure that there is no threads
            if (!list_empty(&castPool -> globalList)) 
            {
                pthread_mutex_unlock(&castPool -> mutexThread);
                continue;
            }

        }
        castPool-> idleWorkers++; //Update the number of ideal workers in queue
        pthread_cond_wait(&castPool->waitThread, &castPool->mutexThread);
        castPool -> idleWorkers --; //After the queue we decrement as we want to remove the total number left after being assigned in queue
        pthread_mutex_unlock(&castPool->mutexThread);
    }

    //Then we have it unlock
    pthread_mutex_unlock(&castPool -> mutexThread);
    currWorker = NULL; //Reset the thread local storage for the worker thread
    return NULL;
}

//This function should create/initalize the new thread pools from the .h file
struct thread_pool * thread_pool_new(int nthreads)
{
    //Allocating the pool struct with malloc, mutex, and condition variable
    struct thread_pool *memoryPool = (struct thread_pool *) 
    malloc(sizeof(struct thread_pool));

    pthread_mutex_init(&memoryPool -> mutexThread, NULL);
    pthread_cond_init(&memoryPool -> waitThread, NULL);
    list_init(&memoryPool -> globalList); //Initalizes the list to be used 
    //in stage 2 now

    //Updating the flag and total threads now after and the workers that are idle at the start
    memoryPool -> verifyShutdown = false;
    memoryPool -> totalThreads = nthreads;
    memoryPool -> idleWorkers = 0;

    //Allocates the worker threads in an array based on the number of threads
    //And then loops to create the threads and update the local queue and pointers for each thread
    memoryPool->workers = malloc(nthreads * sizeof(struct per_worker));

    for (int i = 0; i < nthreads; i ++)
    {
        memoryPool->workers[i].overallPool = memoryPool; //Points back to the pool overall structure
        pthread_mutex_init(&memoryPool -> workers[i].lockingWorker, NULL);//Initalizes the new performance optimization measures for the workers
        list_init(&memoryPool->workers[i].localQueue); //Initalizes the local queue of the worker thread
    }

    for (int i = 0; i < nthreads; i++) {
        int value = pthread_create(&memoryPool->workers[i].threadID, NULL, 
            measurement_thread, &memoryPool->workers[i]); //We make this call so we can
            //update the position value to contain the new created thread

        if (value != 0)
        {
            printf("Error creating thread\n");
            return NULL;
        }
    }
    return memoryPool; //Returns the allocation done
}

//Implementing the thread pool shutdown and destory function
//will basically make sure its shutdown and deallocated properly
void thread_pool_shutdown_and_destroy(struct thread_pool *stopPool)
{
    //Need to lock the mutex again and verify the flag
    pthread_mutex_lock(&stopPool -> mutexThread);
    stopPool -> verifyShutdown = true;

    //Then we need to use the broadcast function as that allows us 
    //to rewake all of the nthreads and unlock
    pthread_cond_broadcast(&stopPool -> waitThread);
    pthread_mutex_unlock(&stopPool -> mutexThread);

    //Now we can loop through all thread ids calling pthread_join
    //on each to make sure everything is deleted
    for (int v = 0; v < stopPool -> totalThreads; v++)
    {
        pthread_join(stopPool -> workers[v].threadID, NULL);//Points to the workers thread ID to join the thread
    }

    //And free and all the pass allocation
    pthread_mutex_destroy(&stopPool->mutexThread);
    pthread_cond_destroy(&stopPool->waitThread);

    for (int h = 0; h < stopPool-> totalThreads; h++) 
    {
        pthread_mutex_destroy(&stopPool->workers[h].lockingWorker);
    }

    free(stopPool->workers);
    free(stopPool);

}

//The point of this function is supposed to able to add to the global queue
//and then update the thread with a signal
struct future * thread_pool_submit(struct thread_pool *pool, 
    fork_join_task_t task, void * data)
{
    //First we allocate the new tasks and update them to contain the status 
    //of each of the tasks that we push
    struct future *startPool = (struct future *) malloc(sizeof(struct future));

    startPool -> overallPool = pool;
    startPool -> futureExec = task;
    startPool -> dataPassed = data; 
    startPool -> dataReturn = NULL;
    startPool -> currentStatus = inQueue; //Update the status to reflect the pushed change

    //updating the data and task fields
    //along with status, conditional variable, and pool pointer
    startPool -> currentStatus = inQueue;
    pthread_cond_init(&startPool->waitConditional, NULL);

    if (currWorker != NULL && currWorker->overallPool == pool) {
        startPool -> overallWorker = &currWorker -> lockingWorker; //references the worker lock

        startPool -> overallWorker = &currWorker -> lockingWorker;
        // If the current thread is a worker thread and belongs to the same pool, add the task to its local queue
        pthread_mutex_lock(&currWorker -> lockingWorker);
        list_push_back(&currWorker->localQueue, &startPool->allElements);
        pthread_mutex_unlock(&currWorker->lockingWorker);

        //Signaling when there are workers are asleep and need to be assigned a task
        //along with unlocking the briefly
        if (pool -> idleWorkers > 0)
        {
            pthread_mutex_lock(&pool -> mutexThread);
            pthread_cond_signal(&pool -> waitThread);
            pthread_mutex_unlock(&pool -> mutexThread);
            //Then we update the unlcok and return the future pointer
        }
         
    } else {
        startPool -> overallWorker = &pool -> mutexThread; //reference to the pool lock
        // If the current thread is an external thread, add the task to the global queue
        pthread_mutex_lock(&pool -> mutexThread);
        list_push_back(&pool -> globalList, &startPool -> allElements);

        //Same idea here with the signaling and unlocking briefly
        pthread_cond_signal(&pool -> waitThread);
        pthread_mutex_unlock(&pool -> mutexThread);
    }   

    return startPool;
}

//Function to get the return data from the future
//after the task has been completed
void * future_get(struct future *f)
{
    //First we need to lock the mutex after optaining the pointer for the specific worker lock not the pool
    pthread_mutex_lock(f -> overallWorker);

    //Instead of having it sleep now, we want the tasks to instead be 
    //implement the first form of helping, basically so the worked thread
    //will instead execute the tasks that have not been started yet (no helping in progress tho)

    //loop while the status of the future isn't done
    //meaning that the task is still either in the queue or in progress
    while (f->currentStatus != isDone) {
        //First we want to check the status of the thread and the status of the 
        //task 
        if (currWorker != NULL && f -> currentStatus == inQueue)
        {
            //Then we remove from queue and mark as in progress, while
            //unlocking the mutex (allowing us to then run the task)
            list_remove(&f -> allElements);
            f -> currentStatus = inProgress;
            pthread_mutex_unlock(f -> overallWorker);

            //Runs the task and updates the return data based on the function pointer 
            //and the data passed, then we relock the mutex, mark as done, and signal
            //the conditional to update
            f->dataReturn = f->futureExec(f -> overallPool, f->dataPassed);
            pthread_mutex_lock(f -> overallWorker);
            f -> currentStatus = isDone;
            pthread_cond_broadcast(&f -> waitConditional);
        }

        else 
        {   
            //Then the external threads need to wait 
            pthread_cond_wait(&f -> waitConditional, f -> overallWorker);
        }
    }
    
    //Once the task is finished
    //We can grab the return data and unlock the mutex before returning the data
    void *res = f->dataReturn;
    pthread_mutex_unlock(f -> overallWorker);
    return res;
}

//Helper function to free the future struct and its conditional variable
//from memory after the task is done and the return data as been obtained
void future_free(struct future *f)
{
    pthread_cond_destroy(&f->waitConditional);
    free(f);
}

