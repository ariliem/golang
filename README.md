# SIS Project: Concurrent Text Analyzer with HTTP API

Финальная версия проекта по курсу *Golang Application Development* (Checkpoints 1–3): асинхронный анализатор текстовых задач с пулом воркеров (Worker Pool), ограниченной очередью в оперативной памяти, HTTP API (`net/http`), управлением контекстами/таймаутами и плавной остановкой (Graceful Shutdown).

---

## 1. Назначение и логика обработки (Checkpoint 1)

Приложение принимает текстовые строки, валидирует входные данные и вычисляет для каждой задачи статистику:
* **`word_count`** — количество слов;
* **`char_count`** — количество символов (рун UTF-8);
* **`vowel_count`** — количество русских и английских гласных букв;
* **`longest_word`** — самое длинное слово без учета знаков препинания.

---

## 2. Архитектура и взаимодействие компонентов (Checkpoints 2 & 3)

```text
HTTP POST /tasks ──> CreateTask() [Pending]
                          │
                     SubmitTaskWithContext()
                          │
                          ▼
              Bounded Queue (chan int, cap = 10)
                          │
          ┌───────────────┼───────────────┐
          ▼               ▼               ▼
      Worker 1        Worker 2        Worker 3
          │               │               │
          └───────────────┼───────────────┘
                          ▼
             InMemoryStorage (sync.RWMutex)
                          ▲
HTTP GET /tasks/{id} ─────┘