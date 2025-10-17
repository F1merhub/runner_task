#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <sys/msg.h>
#include <sys/wait.h>
#include <errno.h>
#include <sys/ipc.h>
#include <sys/time.h>

#define BUFFER_SIZE 100

struct message {
    long message_type;
    char message_data[BUFFER_SIZE];
};

void controller(int runner_count, int message_id);
void runner(int runner_id, int message_id);
int get_message(int message_id, int message_type, struct message* msg);
void send_message(int message_id, int message_type, char* data);

int main(int argc, char* argv[]) 
{
    if (argv[1] == NULL) {
        printf("missing runner count\n");
        exit(0);
    }
    
    int runner_count = atoi(argv[1]);
    
    int message_id = msgget(IPC_PRIVATE, IPC_CREAT | 0666);
    if (message_id == -1) {
        perror("failed to create message queue");
        exit(1);
    }

    if (fork() == 0) {
        controller(runner_count, message_id);
        exit(0);
    }
    
    for (int i = 1; i <= runner_count; i++) {
        if (fork() == 0) {
            runner(i, message_id);
            exit(0);
        }
    }

    for (int i = 0; i <= runner_count; i++) {
        wait(NULL);
    }
    
    if (msgctl(message_id, IPC_RMID, 0) == -1) {
        perror("failed to remove message queue");
        exit(1);
    }
    
    return 0;
}

void controller(int runner_count, int message_id) 
{
    printf("Controller: Starting process\n");
    
    struct message msg;
    int ready_count = 0;
    
    while (ready_count < runner_count) {
        if (get_message(message_id, -runner_count, &msg) != -1) {
            printf("Controller: Runner %s ready\n", msg.message_data);
            ready_count++;
        }
    }

    printf("Controller: Activating first runner\n");
    send_message(message_id, 1, "");

    struct timeval start, end;
    gettimeofday(&start, NULL);   
    
    while (get_message(message_id, runner_count + 1, &msg) == -1) {
        continue; // waiting for completion
    }
    
    gettimeofday(&end, NULL);

    long seconds = (long)(end.tv_sec - start.tv_sec);
    long microseconds = ((end.tv_usec - start.tv_usec));
    if (end.tv_usec < start.tv_usec) {
        seconds--;
        microseconds += 1000000;
    }
    
    printf("Controller: Completed in %ld.%06ld seconds\n", seconds, microseconds);
}

void runner(int runner_id, int message_id) 
{
    printf("Runner %d: Started\n", runner_id);
    
    char data[BUFFER_SIZE];
    snprintf(data, BUFFER_SIZE, "%d", runner_id);
    send_message(message_id, runner_id, data);

    printf("Runner %d: Waiting for signal\n", runner_id);
    
    struct message msg;
    while (get_message(message_id, runner_id, &msg) == -1) {
        continue; // waiting for activation
    }
    
    printf("Runner %d: Received signal\n", runner_id);
    printf("Runner %d: Passing to next runner\n", runner_id);
    send_message(message_id, runner_id + 1, "");
}

int get_message(int message_id, int message_type, struct message* msg) 
{
    if (msgrcv(message_id, msg, sizeof(msg->message_data), message_type, MSG_NOERROR | IPC_NOWAIT) == -1) {
        if (errno != ENOMSG) {
            perror("message receive error");
            exit(1);
        }
        return -1;
    } 
    return 0;
}

void send_message(int message_id, int message_type, char* data) 
{
    struct message msg;
    msg.message_type = message_type;
    snprintf(msg.message_data, sizeof(msg.message_data), "%s", data);
    
    if (msgsnd(message_id, &msg, sizeof(msg.message_data), IPC_NOWAIT) == -1) {
        perror("message send error");
        exit(1);
    }
}