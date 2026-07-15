package main

import (
	"flag"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type queue struct {
	mu        sync.Mutex
	messages  []string
	consumers []chan string
}

type broker struct {
	mu     sync.Mutex
	queues map[string]*queue
}

func (b *broker) getQueue(name string) *queue {
	b.mu.Lock()
	defer b.mu.Unlock()
	q, ok := b.queues[name]
	if !ok {
		q = &queue{}
		b.queues[name] = q
	}
	return q
}

func (b *broker) handlePut(w http.ResponseWriter, r *http.Request) {
	queueName := strings.TrimPrefix(r.URL.Path, "/")
	if queueName == "" {
		http.Error(w, "", http.StatusBadRequest)
		return
	}
	v := r.URL.Query().Get("v")
	if v == "" {
		http.Error(w, "", http.StatusBadRequest)
		return
	}

	q := b.getQueue(queueName)
	q.mu.Lock()
	if len(q.consumers) > 0 {
		ch := q.consumers[0]
		q.consumers[0] = nil
		q.consumers = q.consumers[1:]
		ch <- v
		q.mu.Unlock()
	} else {
		q.messages = append(q.messages, v)
		q.mu.Unlock()
	}
	w.WriteHeader(http.StatusOK)
}

func (b *broker) handleGet(w http.ResponseWriter, r *http.Request) {
	queueName := strings.TrimPrefix(r.URL.Path, "/")
	if queueName == "" {
		http.Error(w, "", http.StatusBadRequest)
		return
	}
	timeout := 0
	if s := r.URL.Query().Get("timeout"); s != "" {
		t, err := strconv.Atoi(s)
		if err != nil || t < 0 {
			http.Error(w, "", http.StatusBadRequest)
			return
		}
		timeout = t
	}

	q := b.getQueue(queueName)
	q.mu.Lock()
	if len(q.messages) > 0 {
		msg := q.messages[0]
		q.messages[0] = ""
		q.messages = q.messages[1:]
		q.mu.Unlock()
		w.Write([]byte(msg))
		return
	}
	if timeout == 0 {
		q.mu.Unlock()
		w.WriteHeader(http.StatusNotFound)
		return
	}

	ch := make(chan string, 1)
	q.consumers = append(q.consumers, ch)
	q.mu.Unlock()

	timer := time.NewTimer(time.Duration(timeout) * time.Second)
	defer timer.Stop()

	select {
	case msg := <-ch:
		w.Write([]byte(msg))
	case <-timer.C:
		if msg, ok := q.detachAndDrain(ch); ok {
			w.Write([]byte(msg))
		} else {
			w.WriteHeader(http.StatusNotFound)
		}
	case <-r.Context().Done():
		// Клиент отключился. Если PUT уже успел отправить сообщение в ch
		// (гонка с отменой контекста), не терять его, а вернуть в начало
		// очереди, чтобы его забрал следующий читатель.
		if msg, ok := q.detachAndDrain(ch); ok {
			q.mu.Lock()
			q.messages = append([]string{msg}, q.messages...)
			q.mu.Unlock()
		}
	}
}

// detachAndDrain удаляет ch из списка ожидающих читателей (если он там ещё
// есть) и проверяет, не успело ли туда прийти сообщение перед этим.
// Возвращает (сообщение, true), если оно было получено, иначе (_, false).
func (q *queue) detachAndDrain(ch chan string) (string, bool) {
	q.mu.Lock()
	for i, c := range q.consumers {
		if c == ch {
			n := len(q.consumers) - 1
			copy(q.consumers[i:], q.consumers[i+1:])
			q.consumers[n] = nil
			q.consumers = q.consumers[:n]
			q.mu.Unlock()
			return "", false
		}
	}
	q.mu.Unlock()
	select {
	case msg := <-ch:
		return msg, true
	default:
		return "", false
	}
}

func main() {
	port := flag.Int("port", 0, "port to listen on")
	flag.Parse()
	if *port == 0 {
		fmt.Fprintln(os.Stderr, "port is required")
		os.Exit(1)
	}

	b := &broker{queues: make(map[string]*queue)}
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			b.handlePut(w, r)
		case http.MethodGet:
			b.handleGet(w, r)
		default:
			http.Error(w, "", http.StatusMethodNotAllowed)
		}
	})

	addr := fmt.Sprintf(":%d", *port)
	fmt.Println("listening on", addr)
	if err := http.ListenAndServe(addr, nil); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
