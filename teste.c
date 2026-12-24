#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <time.h>
#include <unistd.h>
#include <stdint.h>

#define N 5 // quantidade de servidores
#define LIVRE 1
#define AGUAR 2
#define SINC 3
#define QTD 30 // quantidade de atualizações

pthread_mutex_t mutex;
pthread_cond_t cond[N];

int estadoS[N], ticket[N], ticketAtual = 1, *contador, cont = 0;

int esq(int i){
    return (i + N - 1) % N;
}

int dir(int i){
    return (i + 1) % N;
}

int verificarPrioridade(int v, int i){
    if(estadoS[v] == AGUAR && ticket[v] < ticket[i]) return 1;
    else return 0;
}

int iniciarS(int id){
    pthread_mutex_lock(&mutex);
    
    if(cont >= QTD || ticketAtual > QTD){
        pthread_mutex_unlock(&mutex);
        return 0;
    }
    
    estadoS[id] = AGUAR;
    printf("Servidor %d recebeu atualização, aguardando para sincronizar com %d e %d...\n", id, esq(id), dir(id));
    
    ticket[id] = ticketAtual;
    printf("Servidor %d adquiriu o ticket %d\n", id, ticketAtual);
    ticketAtual++;
 
    while(cont < QTD && (estadoS[esq(id)] == SINC || estadoS[dir(id)] == SINC || verificarPrioridade(esq(id), id) || verificarPrioridade(dir(id), id))){
        pthread_cond_wait(&cond[id], &mutex);
    }
    
    if(cont >= QTD){
        estadoS[id] = LIVRE;
        
        for(int i = 0; i < N; i++) if(i != id) pthread_cond_signal(&cond[i]);
    
        pthread_mutex_unlock(&mutex);
        return 0;
    }
    
    estadoS[id] = SINC;
    printf("Sincronização do servidor %d com os servidores %d e %d iniciada...\n", id, esq(id), dir(id));
    contador[id]++;
    cont++;
    
    if(cont >= QTD) for(int i = 0; i < N; i++) if(i != id) pthread_cond_signal(&cond[i]);
    
    pthread_mutex_unlock(&mutex);
    return 1;
}

void finalizarS(int id){
    pthread_mutex_lock(&mutex);
    
    estadoS[id] = LIVRE;
    printf("Sincronização do servidor %d finalizada.\n", id);
    
    pthread_cond_signal(&cond[esq(id)]);
    pthread_cond_signal(&cond[dir(id)]);
    
    pthread_mutex_unlock(&mutex);
}

void* sincronizar(void* arg){
    int id = (int)(intptr_t) arg;
    
    while(cont < QTD){
        usleep(rand() % 1000001 + 1000000); // aguardando receber atualização...

        if(!iniciarS(id)) return NULL;
    
        usleep(rand() % 1000001 + 1000000); // executando...
    
        finalizarS(id);
    }
    
    return NULL;
}

int main(){
    srand(time(NULL));
    contador = calloc(N, sizeof(int)); // inicializando todas as posições com 0
    pthread_mutex_init(&mutex, NULL); // inicializar o mutex
    
    pthread_t servidor[N];
    
    for(int i = 0; i < N; i++){
        pthread_cond_init(&cond[i], NULL); // inicializar as variaveis de condição
        estadoS[i] = LIVRE; // inicializar o estado dos servidores
        pthread_create(&servidor[i], NULL, sincronizar, (void*)(intptr_t)i); // criar threads
    }
    
    for(int i = 0; i < N; i++) pthread_join(servidor[i], NULL); // fazer com que a main espere as threads finalizarem
    
    for(int i = 0; i < N; i++) pthread_cond_destroy(&cond[i]); // mandar as variáveis de condição pro além
    
    pthread_mutex_destroy(&mutex); // mandar o mutex pro além
    
    printf("\n-- Contador --\n");
    for(int i = 0; i < N; i++) printf("Servidor %d realizou %d sincronizações.\n", i, contador[i]);
    
    printf("Total: %d", cont);
    
    free(contador);
    
    return 0;
}