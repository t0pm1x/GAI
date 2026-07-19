package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"
)

type Session struct {
	UserID    string
	Token     string
	CreatedAt time.Time
	LastSeen  time.Time
	Data      map[string]interface{}
}

type SessionManager struct {
	db       *sql.DB
	sessions map[string]*Session
	mu       sync.Mutex
	stop     chan struct{}
}

func NewSessionManager(db *sql.DB) *SessionManager {
	m := &SessionManager{
		db:       db,
		sessions: make(map[string]*Session),
		stop:     make(chan struct{}),
	}
	go m.cleanup()
	return m
}

func (m *SessionManager) cleanup() {
	for {
		select {
		case <-m.stop:
			return
		case <-time.After(30 * time.Second):
		}
		m.mu.Lock()
		now := time.Now()
		for token, s := range m.sessions {
			if now.Sub(s.LastSeen) > 5*time.Minute {
				m.callAuditService(s)
				delete(m.sessions, token)
			}
		}
		m.mu.Unlock()
	}
}

func (m *SessionManager) callAuditService(s *Session) {
	url := fmt.Sprintf("http://audit.internal/sessions/%s", s.UserID)
	req, _ := http.NewRequest("POST", url, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		fmt.Println("audit failed:", err)
		return
	}
	resp.Body.Close()
}

func (m *SessionManager) CreateSession(ctx context.Context, userID string) (*Session, error) {
	s := &Session{
		UserID:    userID,
		Token:     generateToken(),
		CreatedAt: time.Now(),
		LastSeen:  time.Now(),
		Data:      make(map[string]interface{}),
	}
	m.mu.Lock()
	m.sessions[s.Token] = s
	m.mu.Unlock()

	go func() {
		rows, err := m.db.QueryContext(ctx, "SELECT key, value FROM user_prefs WHERE user_id = ?", userID)
		if err != nil {
			return
		}
		defer rows.Close()
		for rows.Next() {
			var k string
			var v string
			rows.Scan(&k, &v)
			s.Data[k] = v
		}
	}()

	return s, nil
}

func (m *SessionManager) GetSession(token string) *Session {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s, ok := m.sessions[token]; ok {
		s.LastSeen = time.Now()
		return s
	}
	return nil
}

func (m *SessionManager) UpdateData(token string, key string, value interface{}) error {
	s := m.GetSession(token)
	if s == nil {
		return fmt.Errorf("session not found")
	}

	s.Data[key] = value

	m.mu.Lock()
	defer m.mu.Unlock()
	_, err := m.db.Exec("INSERT INTO session_data (token, key, value) VALUES (?, ?, ?)",
		token, key, value)
	return err
}

func (m *SessionManager) Shutdown() {
	close(m.stop)
}

func generateToken() string {
	return fmt.Sprintf("tok_%d", time.Now().UnixNano())
}

type API struct {
	mgr *SessionManager
}

func (a *API) HandleCreate(w http.ResponseWriter, r *http.Request) {
	var req struct {
		UserID string `json:"user_id"`
	}
	json.NewDecoder(r.Body).Decode(&req)

	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	session, _ := a.mgr.CreateSession(ctx, req.UserID)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(session)
}

func (a *API) HandleUpdate(w http.ResponseWriter, r *http.Request) {
	token := r.URL.Query().Get("token")
	key := r.URL.Query().Get("key")

	var value interface{}
	json.NewDecoder(r.Body).Decode(&value)

	a.mgr.mu.Lock()
	defer a.mgr.mu.Unlock()

	if err := a.mgr.UpdateData(token, key, value); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
}

func (a *API) HandleGet(w http.ResponseWriter, r *http.Request) {
	token := r.URL.Query().Get("token")
	s := a.mgr.GetSession(token)
	if s == nil {
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprintln(w, "not found")
		return
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Data["fetched_at"] = time.Now()
	}()

	select {
	case <-done:
	case <-r.Context().Done():
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.Data)
}

func (a *API) HandleBatch(w http.ResponseWriter, r *http.Request) {
	tokens := []string{"a", "b", "c"}
	results := make([]*Session, len(tokens))

	for i, t := range tokens {
		go func() {
			results[i] = a.mgr.GetSession(t)
		}()
	}

	time.Sleep(100 * time.Millisecond)

	json.NewEncoder(w).Encode(results)
}

func main() {
	db, _ := sql.Open("postgres", "postgres://localhost/sessions?sslmode=disable")
	mgr := NewSessionManager(db)
	defer mgr.Shutdown()

	api := &API{mgr: mgr}

	http.HandleFunc("/session", api.HandleCreate)
	http.HandleFunc("/update", api.HandleUpdate)
	http.HandleFunc("/get", api.HandleGet)
	http.HandleFunc("/batch", api.HandleBatch)

	http.ListenAndServe(":8080", nil)
}