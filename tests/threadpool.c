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

//Stage 1 requires implementation of the skeleton structure based on the threadpool.h
//methods, but we dont want to implement the thread_pool submit and and future_get() methods yet

//First we need to define the structs and functions 
//that the thread pool should have access 
struct thread_pool {

    pthread_t *creatingThreads; //Will store the N threads tied to each of the ids
    int totalThreads; //Total threads counted
    pthread_mutex_t mutexThread;
    //Represents the locking mutex of the threads
    pthread_cond_t waitThread; //This represents the condition variable 
    //of the thread which will wait for the specific condition result
    bool verifyShutdown; //Flag to verify that the shut down occured properly

    struct list globalList; //Represents the global list of all the threads
    //currently within
};

//Need to define the struct for the future and all its proper fields 
//basically it should be able to hold everything about the task, like 
//running state, etc
struct future {

    fork_join_task_t futureExec; //pointer for the function to exec
    void * data; //Represents the data to pass through
    void * stored; //Represents what it returns

    enum inQueue; //tracking state for when its in queue, in progress, and done
    enum inProgress;
    enum isDone;

    pthread_cond_t waitConditional; //Like in thread pool except it used to wait
    //except operates based on the conditional state
    struct thread_pool *mutexPool; //Points back to the pool to find the mutex
};


//This function should represent the sleeping aspect, more specifically its
//tied to how the threads are interacting through its conditional variable
static void *measurement_thread(void *argThread)
{
    //First we want the thread arg to be able to access the entire thread pool
    //along with locking the mutex
    struct thread_pool *castPool = (struct thread_pool *)argThread;
    pthread_mutex_lock(&castPool -> mutexThread);

    //Now that the mutex is locked we need to loop through and ensure that
    //the thread was properly shutdown from the lock, if not then we highlight
    //the condition variable to catch with the sleep
    while (!castPool->verifyShutdown)
    {
        pthread_cond_wait(&castPool->waitThread, &castPool->mutexThread);
    }

    //Then we have it unlock
    pthread_mutex_unlock(&castPool -> mutexThread);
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

    //Updating the flag and total threads now after
    memoryPool -> verifyShutdown = false;
    memoryPool -> totalThreads = nthreads;

    //Doing this allows us to then allocate the array of thread IDS,
    //which we can loop through 
    memoryPool->creatingThreads = malloc(nthreads * sizeof(pthread_t));

    for (int i = 0; i < nthreads; i ++)
    {
        int value = pthread_create(&memoryPool -> creatingThreads[i], NULL, 
            measurement_thread, memoryPool); //We make this call so we can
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
        pthread_join(stopPool -> creatingThreads[v], NULL);
    }

    //And free and all the pass allocation
    pthread_mutex_destroy(&stopPool->mutexThread);
    pthread_cond_destroy(&stopPool->waitThread);

    free(stopPool->creatingThreads);
    free(stopPool);

}

//Other stub functions implemented in the next phase
struct future * thread_pool_submit(struct thread_pool *pool, 
    fork_join_task_t task, void * data)
{
    //The point of this function is supposed to able to add to the global queue
    //and then update the thread with a signal
}

void * future_get(struct future *f)
{
    return NULL;
}

void future_free(struct future *f)
{

}

