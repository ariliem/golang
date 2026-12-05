package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sis-ptoject/analyzer"
	"syscall"
	"time"
)

func main() {
	storage := analyzer.NewInMemoryStorage()
	service := analyzer.NewServiceWithOptions(storage, 3, 10, 5*time.Second)
	service.Start()

	handler := analyzer.NewHandler(service)
	server := &http.Server{
		Addr:         ":8080",
		Handler:      handler.Routes(),
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	stopSig := make(chan os.Signal, 1)
	signal.Notify(stopSig, os.Interrupt, syscall.SIGTERM)

	go func() {
		fmt.Println("HTTP-сервер запущен на http://localhost:8080")
		fmt.Println("Эндпоинты: POST /tasks, GET /tasks/{id}, DELETE /tasks/{id}")
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			fmt.Printf("Ошибка запуска HTTP-сервера: %v\n", err)
			os.Exit(1)
		}
	}()

	<-stopSig
	fmt.Println("\nПолучен сигнал завершения. Начинаем Graceful Shutdown...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		fmt.Printf("Таймаут остановки HTTP-сервера: %v\n", err)
	} else {
		fmt.Println("HTTP-сервер успешно остановлен.")
	}

	if err := service.ShutdownWithContext(shutdownCtx); err != nil {
		fmt.Printf("Таймаут завершения воркеров: %v\n", err)
	} else {
		fmt.Println("Все воркеры завершили работу.")
	}
}
