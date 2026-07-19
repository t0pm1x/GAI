package main

import (
    "fmt"
    "sync"
)

func goroutineLeak() {
    ch := make(chan int)
    go func() {
        ch <- 1
    }()
    fmt.Println(<-ch)
}

func forgottenUnlock() {
    var mu sync.Mutex
    mu.Lock()
    fmt.Println("locked forever")
}

func ignoredError() {
    f, _ := openFileHelper("x")
    defer f.Close()
}

func openFileHelper(name string) (interface{ Close() error }, error) {
    return nil, fmt.Errorf("stub")
}

func main() {
    goroutineLeak()
    forgottenUnlock()
    ignoredError()
}
