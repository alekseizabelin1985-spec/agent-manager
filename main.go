package main

import (
	"bytes"
	"container/heap"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"gopkg.in/yaml.v3"
)

// ---------- Models ----------

type Skill struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description"`
	Body        string `json:"body"`
}

type Provider struct {
	Name     string `yaml:"name" json:"name"`
	BaseURL  string `yaml:"base_url" json:"base_url"`
	APIKey   string `yaml:"api_key" json:"api_key"`
	Model    string `yaml:"model" json:"model"`
	Priority int    `yaml:"priority" json:"priority"` // higher = tried first (default 0)
}

type ModelConfig struct {
	Primary  Provider   `yaml:"primary" json:"primary"`
	Fallbacks []Provider `yaml:"fallbacks,omitempty" json:"fallbacks,omitempty"`
}

type Routine struct {
	Name     string        `yaml:"name" json:"name"`
	Interval string        `yaml:"interval" json:"interval"` // e.g. "1h", "30m", "24h"
	Prompt   string        `yaml:"prompt" json:"prompt"`
	
	// Runtime
	stopChan chan struct{} `json:"-" yaml:"-"`
}

type KafkaConfig struct {
	Brokers []string `yaml:"brokers" json:"brokers"`
	Topics  []string `yaml:"topics" json:"topics"`
	Group   string   `yaml:"group" json:"group"`
}

type Tool struct {
	Name        string                 `yaml:"name" json:"name"`
	Description string                 `yaml:"description" json:"description"`
	URL         string                 `yaml:"url" json:"url"`
	Method      string                 `yaml:"method" json:"method"`
	Headers     map[string]string      `yaml:"headers,omitempty" json:"headers,omitempty"`
	BodyTemplate string                `yaml:"body_template,omitempty" json:"body_template,omitempty"`
}

type WebhookConfig struct {
	Secret string `yaml:"secret" json:"secret"`
	Path   string `yaml:"path" json:"path"`
}

type Agent struct {
	ID           string         `json:"id" yaml:"-"`
	Name         string         `yaml:"name" json:"name"`
	Description  string         `yaml:"description" json:"description"`
	SystemPrompt string         `yaml:"system_prompt" json:"system_prompt"`
	Skills       []string       `yaml:"skills" json:"skills"`
	Model        ModelConfig    `yaml:"model" json:"model"`
	Routines     []Routine      `yaml:"routines,omitempty" json:"routines"`
	Kafka        *KafkaConfig   `yaml:"kafka,omitempty" json:"kafka,omitempty"`
	Tools        []Tool         `yaml:"tools,omitempty" json:"tools,omitempty"`
	Webhook      *WebhookConfig `yaml:"webhook,omitempty" json:"webhook,omitempty"`

	// Runtime (not persisted in YAML)
	mu       sync.Mutex    `json:"-" yaml:"-"`
	history  []Message     `json:"-" yaml:"-"`
	running  bool          `json:"-" yaml:"-"`
	stopChan chan struct{} `json:"-" yaml:"-"`
	memDir   string        `json:"-" yaml:"-"`
	vindex   *VectorIndex  `json:"-" yaml:"-"`
}

type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
	Time    string `json:"time,omitempty"`
}

// ---------- Storage ----------

var (
	skillsDir    = "skills"
	agentsDir    = "agents"
	providersFile = "providers.yaml"
	agents       = make(map[string]*Agent)
	agentsMu     sync.RWMutex
)

type GlobalProvider struct {
	ID      string `yaml:"id" json:"id"`
	Name    string `yaml:"name" json:"name"`
	BaseURL string `yaml:"base_url" json:"base_url"`
	Model   string `yaml:"model" json:"model"`
	APIKey  string `yaml:"api_key" json:"api_key"`
}

type ProvidersConfig struct {
	Providers []GlobalProvider `yaml:"providers" json:"providers"`
}

func loadProviders() []GlobalProvider {
	data, err := os.ReadFile(providersFile)
	if err != nil {
		return []GlobalProvider{}
	}
	var cfg ProvidersConfig
	yaml.Unmarshal(data, &cfg)
	return cfg.Providers
}

func saveProviders(list []GlobalProvider) error {
	cfg := ProvidersConfig{Providers: list}
	data, err := yaml.Marshal(cfg)
	if err != nil {
		return err
	}
	return os.WriteFile(providersFile, data, 0644)
}

func loadSkill(id string) *Skill {
	path := filepath.Join(skillsDir, id, "SKILL.md")
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	text := string(data)
	skill := &Skill{ID: id}
	
	if strings.HasPrefix(text, "---") {
		parts := strings.SplitN(text, "---", 3)
		if len(parts) >= 3 {
			var meta map[string]interface{}
			yaml.Unmarshal([]byte(parts[1]), &meta)
			if n, ok := meta["name"].(string); ok {
				skill.Name = n
			}
			if d, ok := meta["description"].(string); ok {
				skill.Description = d
			}
			skill.Body = strings.TrimSpace(parts[2])
			return skill
		}
	}
	skill.Name = id
	skill.Body = text
	return skill
}

func listSkills() []*Skill {
	var result []*Skill
	entries, _ := os.ReadDir(skillsDir)
	for _, e := range entries {
		if e.IsDir() {
			if s := loadSkill(e.Name()); s != nil {
				result = append(result, s)
			}
		}
	}
	return result
}

func loadAgentFromFile(id string) *Agent {
	path := filepath.Join(agentsDir, id+".yaml")
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var a Agent
	if err := yaml.Unmarshal(data, &a); err != nil {
		return nil
	}
	a.ID = id
	a.history = []Message{}
	a.stopChan = make(chan struct{})
	a.memDir = filepath.Join(agentsDir, id, "memory")
	os.MkdirAll(a.memDir, 0755)
	a.vindex = NewVectorIndex()
	a.vindex.Load(a.vectorsPath())
	return &a
}

func saveAgent(a *Agent) error {
	path := filepath.Join(agentsDir, a.ID+".yaml")
	data, err := yaml.Marshal(a)
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0644)
}

func loadAllAgents() {
	entries, _ := os.ReadDir(agentsDir)
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".yaml") {
			id := strings.TrimSuffix(e.Name(), ".yaml")
			if a := loadAgentFromFile(id); a != nil {
				agents[id] = a
				go a.Start() // persistent agent
			}
		}
	}
}

type NoteVector struct {
	Name    string    `json:"name"`
	Content string    `json:"content"`
	Vector  []float32 `json:"vector"`
}

// ---------- Vector Index ----------

type scoredItem struct {
	nv    NoteVector
	score float32
}

// min-heap for top-K (we want the largest scores, so invert)
type scoreHeap []scoredItem

func (h scoreHeap) Len() int            { return len(h) }
func (h scoreHeap) Less(i, j int) bool  { return h[i].score < h[j].score } // min-heap
func (h scoreHeap) Swap(i, j int)       { h[i], h[j] = h[j], h[i] }
func (h *scoreHeap) Push(x interface{}) { *h = append(*h, x.(scoredItem)) }
func (h *scoreHeap) Pop() interface{} {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}

type VectorIndex struct {
	items map[string]NoteVector
	mu    sync.RWMutex
}

func NewVectorIndex() *VectorIndex {
	return &VectorIndex{items: make(map[string]NoteVector)}
}

func (vi *VectorIndex) Add(nv NoteVector) {
	vi.mu.Lock()
	defer vi.mu.Unlock()
	vi.items[nv.Name] = nv
}

func (vi *VectorIndex) Delete(name string) {
	vi.mu.Lock()
	defer vi.mu.Unlock()
	delete(vi.items, name)
}

func (vi *VectorIndex) Search(qvec []float32, topK int, threshold float32) []NoteVector {
	vi.mu.RLock()
	defer vi.mu.RUnlock()

	if len(vi.items) == 0 {
		return nil
	}

	h := &scoreHeap{}
	heap.Init(h)

	for _, nv := range vi.items {
		score := cosine(qvec, nv.Vector)
		if score < threshold {
			continue
		}
		if h.Len() < topK {
			heap.Push(h, scoredItem{nv, score})
		} else if score > (*h)[0].score {
			heap.Pop(h)
			heap.Push(h, scoredItem{nv, score})
		}
	}

	// Extract in descending order
	result := make([]NoteVector, h.Len())
	for i := h.Len() - 1; i >= 0; i-- {
		result[i] = heap.Pop(h).(scoredItem).nv
	}
	return result
}

func (vi *VectorIndex) Count() int {
	vi.mu.RLock()
	defer vi.mu.RUnlock()
	return len(vi.items)
}

func (vi *VectorIndex) Save(path string) error {
	vi.mu.RLock()
	defer vi.mu.RUnlock()
	list := make([]NoteVector, 0, len(vi.items))
	for _, v := range vi.items {
		list = append(list, v)
	}
	data, _ := json.MarshalIndent(list, "", "  ")
	return os.WriteFile(path, data, 0644)
}

func (vi *VectorIndex) Load(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var list []NoteVector
	if err := json.Unmarshal(data, &list); err != nil {
		return err
	}
	vi.mu.Lock()
	defer vi.mu.Unlock()
	vi.items = make(map[string]NoteVector)
	for _, v := range list {
		vi.items[v.Name] = v
	}
	return nil
}

func (a *Agent) vectorsPath() string {
	return filepath.Join(a.memDir, "vectors.json")
}

func (a *Agent) embed(text string) ([]float32, error) {
	p := a.Model.Primary
	if p.BaseURL == "" {
		return nil, fmt.Errorf("no primary provider")
	}
	apiKey := p.APIKey
	if apiKey == "" {
		apiKey = os.Getenv("OPENAI_API_KEY")
	}
	if apiKey == "" && !strings.Contains(p.BaseURL, "localhost") {
		return nil, fmt.Errorf("no api key")
	}

	body, _ := json.Marshal(map[string]interface{}{
		"input": text,
		"model": "text-embedding-3-small",
	})
	req, _ := http.NewRequest("POST", strings.TrimRight(p.BaseURL, "/")+"/embeddings", bytes.NewReader(body))
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(resp.Body)

	var result struct {
		Data []struct {
			Embedding []float32 `json:"embedding"`
		} `json:"data"`
	}
	if err := json.Unmarshal(respBody, &result); err != nil || len(result.Data) == 0 {
		return nil, fmt.Errorf("embed failed")
	}
	return result.Data[0].Embedding, nil
}

func cosine(a, b []float32) float32 {
	if len(a) != len(b) || len(a) == 0 {
		return 0
	}
	var dot, na, nb float32
	for i := range a {
		dot += a[i] * b[i]
		na += a[i] * a[i]
		nb += b[i] * b[i]
	}
	if na == 0 || nb == 0 {
		return 0
	}
	return dot / (float32(math.Sqrt(float64(na))) * float32(math.Sqrt(float64(nb))))
}

func (a *Agent) indexNote(name, content string) {
	vec, err := a.embed(content)
	if err != nil {
		log.Printf("[agent:%s] embed failed for %s: %v", a.ID, name, err)
		return
	}
	a.vindex.Add(NoteVector{Name: name, Content: content, Vector: vec})
	a.vindex.Save(a.vectorsPath())
}

func (a *Agent) searchMemory(query string, topK int) []NoteVector {
	if a.vindex.Count() == 0 {
		return nil
	}
	qvec, err := a.embed(query)
	if err != nil {
		return nil
	}
	return a.vindex.Search(qvec, topK, 0.25)
}

func (a *Agent) memoryContextFor(query string) string {
	relevant := a.searchMemory(query, 3)
	if len(relevant) == 0 {
		// fallback to all notes if no vectors
		return a.memoryContext()
	}
	var b strings.Builder
	b.WriteString("## Релевантная память\n\n")
	for _, nv := range relevant {
		content := nv.Content
		if len(content) > 1200 {
			content = content[:1200] + "..."
		}
		b.WriteString("### " + nv.Name + "\n")
		b.WriteString(content)
		b.WriteString("\n\n")
	}
	return b.String()
}

func (a *Agent) ListNotes() []string {
	entries, err := os.ReadDir(a.memDir)
	if err != nil {
		return nil
	}
	var notes []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".md") {
			notes = append(notes, strings.TrimSuffix(e.Name(), ".md"))
		}
	}
	return notes
}

func (a *Agent) ReadNote(name string) (string, error) {
	path := filepath.Join(a.memDir, name+".md")
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func (a *Agent) WriteNote(name, content string) error {
	name = strings.TrimSuffix(name, ".md")
	name = regexp.MustCompile(`[^a-zA-Z0-9_\-]`).ReplaceAllString(name, "_")
	if name == "" {
		name = fmt.Sprintf("note_%d", time.Now().Unix())
	}
	path := filepath.Join(a.memDir, name+".md")
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		return err
	}
	// Index for vector search
	go a.indexNote(name, content)
	return nil
}

func (a *Agent) DeleteNote(name string) error {
	path := filepath.Join(a.memDir, name+".md")
	os.Remove(path)
	a.vindex.Delete(name)
	a.vindex.Save(a.vectorsPath())
	return nil
}

func (a *Agent) memoryContext() string {
	notes := a.ListNotes()
	if len(notes) == 0 {
		return ""
	}
	var b strings.Builder
	b.WriteString("## Память агента\n\n")
	for _, name := range notes {
		content, err := a.ReadNote(name)
		if err != nil {
			continue
		}
		// Limit each note to avoid huge prompts
		if len(content) > 1500 {
			content = content[:1500] + "\n..."
		}
		b.WriteString("### " + name + "\n")
		b.WriteString(content)
		b.WriteString("\n\n")
	}
	return b.String()
}

func (a *Agent) Start() {
	a.mu.Lock()
	if a.running {
		a.mu.Unlock()
		return
	}
	a.running = true
	a.mu.Unlock()

	log.Printf("[agent:%s] started", a.ID)

	// Start routines
	for i := range a.Routines {
		go a.runRoutine(&a.Routines[i])
	}

	// Start Kafka/Redpanda listener if configured
	if a.Kafka != nil && len(a.Kafka.Brokers) > 0 && len(a.Kafka.Topics) > 0 {
		go a.listenKafka()
	}

	// Keep the agent alive
	<-a.stopChan
	log.Printf("[agent:%s] stopped", a.ID)
}

func (a *Agent) Stop() {
	close(a.stopChan)
	for i := range a.Routines {
		if a.Routines[i].stopChan != nil {
			close(a.Routines[i].stopChan)
		}
	}
}

func (a *Agent) listenKafka() {
	log.Printf("[agent:%s] kafka listener started (topics: %v)", a.ID, a.Kafka.Topics)
	// Placeholder for real kafka-go / sarama.
	// Replace with actual consumer in production.
	<-a.stopChan
	log.Printf("[agent:%s] kafka listener stopped", a.ID)
}

func (a *Agent) HandleEvent(source, payload string) {
	prompt := fmt.Sprintf("Событие из %s:\n%s\n\nДействуй согласно своим инструкциям и навыкам.", source, payload)
	go func() {
		if _, err := a.SendMessage(prompt); err != nil {
			log.Printf("[agent:%s] event handling error: %v", a.ID, err)
		}
	}()
}

func SendToAgent(fromID, toID, message string) error {
	agentsMu.RLock()
	target, ok := agents[toID]
	agentsMu.RUnlock()
	if !ok {
		return fmt.Errorf("agent %s not found", toID)
	}
	prompt := fmt.Sprintf("Сообщение от агента «%s»:\n%s", fromID, message)
	go func() {
		if _, err := target.SendMessage(prompt); err != nil {
			log.Printf("[agent:%s] failed to receive message from %s: %v", toID, fromID, err)
		}
	}()
	return nil
}

func (a *Agent) runRoutine(r *Routine) {
	duration, err := time.ParseDuration(r.Interval)
	if err != nil || duration < time.Minute {
		duration = 1 * time.Hour // default
	}

	r.stopChan = make(chan struct{})
	ticker := time.NewTicker(duration)
	defer ticker.Stop()

	log.Printf("[agent:%s] routine «%s» started (every %s)", a.ID, r.Name, duration)

	for {
		select {
		case <-a.stopChan:
			return
		case <-r.stopChan:
			return
		case <-ticker.C:
			log.Printf("[agent:%s] running routine: %s", a.ID, r.Name)
			go func(prompt string) {
				if _, err := a.SendMessage(prompt); err != nil {
					log.Printf("[agent:%s] routine error: %v", a.ID, err)
				}
			}(r.Prompt)
		}
	}
}

func (a *Agent) SendMessage(userText string) (string, error) {
	a.mu.Lock()
	a.history = append(a.history, Message{
		Role:    "user",
		Content: userText,
		Time:    time.Now().Format(time.RFC3339),
	})
	if len(a.history) > 20 {
		a.history = a.history[len(a.history)-20:]
	}
	history := append([]Message{}, a.history...)
	a.mu.Unlock()

	reply, loaded, err := a.callLLM(history, userText)
	if err != nil {
		return "", err
	}

	a.mu.Lock()
	a.history = append(a.history, Message{
		Role:    "assistant",
		Content: reply,
		Time:    time.Now().Format(time.RFC3339),
	})
	a.mu.Unlock()

	if len(loaded) > 0 {
		log.Printf("[agent:%s] loaded skills: %v", a.ID, loaded)
	}
	return reply, nil
}

func (a *Agent) sortedProviders() []Provider {
	providers := []Provider{a.Model.Primary}
	providers = append(providers, a.Model.Fallbacks...)

	// Sort by priority descending (higher first)
	for i := 0; i < len(providers); i++ {
		for j := i + 1; j < len(providers); j++ {
			if providers[j].Priority > providers[i].Priority {
				providers[i], providers[j] = providers[j], providers[i]
			}
		}
	}
	return providers
}

func (a *Agent) callLLM(messages []Message, query string) (string, []string, error) {
	providers := a.sortedProviders()

	var lastErr error
	loaded := []string{}

	for _, p := range providers {
		if p.BaseURL == "" || p.Model == "" {
			continue
		}
		apiKey := p.APIKey
		if apiKey == "" {
			apiKey = os.Getenv("OPENAI_API_KEY")
		}
		if apiKey == "" && !strings.Contains(p.BaseURL, "localhost") && !strings.Contains(p.BaseURL, "127.0.0.1") {
			lastErr = fmt.Errorf("no api key for %s", p.Name)
			continue
		}

		maxRounds := 3
		for i := 0; i < maxRounds; i++ {
			sys := a.buildSystemPrompt(loaded, query)
			full := []Message{{Role: "system", Content: sys}}
			full = append(full, messages...)

			body, _ := json.Marshal(map[string]interface{}{
				"model":       p.Model,
				"messages":    full,
				"temperature": 0.7,
			})

			req, _ := http.NewRequest("POST", strings.TrimRight(p.BaseURL, "/")+"/chat/completions", bytes.NewReader(body))
			if apiKey != "" {
				req.Header.Set("Authorization", "Bearer "+apiKey)
			}
			req.Header.Set("Content-Type", "application/json")

			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				lastErr = err
				log.Printf("[agent:%s] provider %s (prio %d) failed: %v", a.ID, p.Name, p.Priority, err)
				break
			}
			respBody, _ := io.ReadAll(resp.Body)
			resp.Body.Close()

			if resp.StatusCode >= 400 {
				lastErr = fmt.Errorf("%s returned %d", p.Name, resp.StatusCode)
				log.Printf("[agent:%s] provider %s (prio %d) status %d", a.ID, p.Name, p.Priority, resp.StatusCode)
				break
			}

			var result struct {
				Choices []struct {
					Message struct {
						Content string `json:"content"`
					} `json:"message"`
				} `json:"choices"`
			}
			json.Unmarshal(respBody, &result)
			if len(result.Choices) == 0 {
				lastErr = fmt.Errorf("no choices from %s", p.Name)
				break
			}
			content := result.Choices[0].Message.Content

			// Progressive skill loading
			re := regexp.MustCompile(`(?i)LOAD_SKILL:\s*([a-z0-9\-]+)`)
			if m := re.FindStringSubmatch(content); m != nil {
				skillID := strings.ToLower(m[1])
				for _, s := range listSkills() {
					if s.ID == skillID || strings.ToLower(s.Name) == skillID {
						skillID = s.ID
						break
					}
				}
				found := false
				for _, id := range loaded {
					if id == skillID {
						found = true
						break
					}
				}
				if !found && loadSkill(skillID) != nil {
					loaded = append(loaded, skillID)
					cleaned := re.ReplaceAllString(content, "")
					messages = append(messages, Message{Role: "assistant", Content: strings.TrimSpace(cleaned)})
					messages = append(messages, Message{Role: "user", Content: fmt.Sprintf("[Система] Навык «%s» загружен. Продолжай.", skillID)})
					continue
				}
			}
			log.Printf("[agent:%s] used provider: %s (priority %d)", a.ID, p.Name, p.Priority)
			return content, loaded, nil
		}
	}

	if lastErr == nil {
		lastErr = fmt.Errorf("all providers failed")
	}
	return "", loaded, lastErr
}

func (a *Agent) callExternalTool(name string, args map[string]interface{}) (string, error) {
	var tool *Tool
	for i := range a.Tools {
		if a.Tools[i].Name == name {
			tool = &a.Tools[i]
			break
		}
	}
	if tool == nil {
		return "", fmt.Errorf("tool %s not found", name)
	}

	method := tool.Method
	if method == "" {
		method = "POST"
	}

	var body []byte
	if tool.BodyTemplate != "" {
		// Simple template replace
		tpl := tool.BodyTemplate
		for k, v := range args {
			tpl = strings.ReplaceAll(tpl, "{{"+k+"}}", fmt.Sprintf("%v", v))
		}
		body = []byte(tpl)
	} else if len(args) > 0 {
		body, _ = json.Marshal(args)
	}

	req, err := http.NewRequest(method, tool.URL, bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range tool.Headers {
		req.Header.Set(k, v)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(resp.Body)
	return string(respBody), nil
}

func (a *Agent) handleWebhook(payload map[string]interface{}) {
	msg := fmt.Sprintf("[Webhook] Получено событие: %v", payload)
	go a.SendMessage(msg)
}
	var b strings.Builder
	b.WriteString(strings.TrimSpace(a.SystemPrompt))
	b.WriteString("\n\n")

	// Semantic memory retrieval
	if mem := a.memoryContextFor(query); mem != "" {
		b.WriteString(mem)
		b.WriteString("\n")
	}

	var available []string
	var full []string
	for _, sid := range a.Skills {
		s := loadSkill(sid)
		if s == nil {
			continue
		}
		available = append(available, fmt.Sprintf("- **%s**: %s", s.Name, s.Description))
		for _, l := range loaded {
			if l == s.ID || l == s.Name {
				full = append(full, fmt.Sprintf("### Навык: %s\n\n%s", s.Name, s.Body))
			}
		}
	}

	if len(available) > 0 {
		b.WriteString("## Доступные навыки\n\n")
		b.WriteString(strings.Join(available, "\n"))
		b.WriteString("\n\nЕсли нужны подробные инструкции по навыку, ответь строго:\nLOAD_SKILL: имя-навыка\n")
	}
	if len(full) > 0 {
		b.WriteString("\n\n## Загруженные навыки\n\n")
		b.WriteString(strings.Join(full, "\n\n---\n\n"))
	}
	return b.String()
}

// ---------- HTTP ----------

func main() {
	os.MkdirAll(skillsDir, 0755)
	os.MkdirAll(agentsDir, 0755)
	loadAllAgents()

	r := gin.Default()
	r.LoadHTMLGlob("templates/*")

	r.GET("/", func(c *gin.Context) {
		agentsMu.RLock()
		list := make([]*Agent, 0, len(agents))
		for _, a := range agents {
			list = append(list, a)
		}
		agentsMu.RUnlock()
		c.HTML(http.StatusOK, "index.html", gin.H{
			"agents": list,
			"skills": listSkills(),
		})
	})

	r.GET("/api/providers", func(c *gin.Context) {
		c.JSON(http.StatusOK, loadProviders())
	})

	r.POST("/api/providers", func(c *gin.Context) {
		var p GlobalProvider
		if err := c.BindJSON(&p); err != nil || p.ID == "" {
			c.JSON(400, gin.H{"error": "id required"})
			return
		}
		list := loadProviders()
		found := false
		for i, existing := range list {
			if existing.ID == p.ID {
				list[i] = p
				found = true
				break
			}
		}
		if !found {
			list = append(list, p)
		}
		if err := saveProviders(list); err != nil {
			c.JSON(500, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	r.DELETE("/api/providers/:id", func(c *gin.Context) {
		id := c.Param("id")
		list := loadProviders()
		var next []GlobalProvider
		for _, p := range list {
			if p.ID != id {
				next = append(next, p)
			}
		}
		saveProviders(next)
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	r.GET("/api/skills", func(c *gin.Context) {
		c.JSON(http.StatusOK, listSkills())
	})

	r.GET("/api/agents/:id", func(c *gin.Context) {
		agentsMu.RLock()
		a, ok := agents[c.Param("id")]
		agentsMu.RUnlock()
		if !ok {
			c.JSON(404, gin.H{"error": "not found"})
			return
		}
		c.JSON(http.StatusOK, a)
	})

	r.PUT("/api/agents/:id", func(c *gin.Context) {
		id := c.Param("id")
		var req struct {
			Name         string         `json:"name"`
			Description  string         `json:"description"`
			SystemPrompt string         `json:"system_prompt"`
			Skills       []string       `json:"skills"`
			Model        ModelConfig    `json:"model"`
			Webhook      *WebhookConfig `json:"webhook"`
		}
		if err := c.BindJSON(&req); err != nil {
			c.JSON(400, gin.H{"error": "bad request"})
			return
		}
		agentsMu.Lock()
		a, ok := agents[id]
		if !ok {
			agentsMu.Unlock()
			c.JSON(404, gin.H{"error": "not found"})
			return
		}
		if req.Name != "" {
			a.Name = req.Name
		}
		a.Description = req.Description
		a.SystemPrompt = req.SystemPrompt
		a.Skills = req.Skills
		if req.Model.Primary.BaseURL != "" {
			a.Model = req.Model
		}
		a.Webhook = req.Webhook
		if err := saveAgent(a); err != nil {
			agentsMu.Unlock()
			c.JSON(500, gin.H{"error": err.Error()})
			return
		}
		agentsMu.Unlock()
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	r.DELETE("/api/agents/:id", func(c *gin.Context) {
		id := c.Param("id")
		agentsMu.Lock()
		a, ok := agents[id]
		if !ok {
			agentsMu.Unlock()
			c.JSON(404, gin.H{"error": "not found"})
			return
		}
		a.Stop()
		delete(agents, id)
		agentsMu.Unlock()

		os.Remove(filepath.Join(agentsDir, id+".yaml"))
		os.RemoveAll(filepath.Join(agentsDir, id))
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	r.POST("/api/agents/:id/stop", func(c *gin.Context) {
		agentsMu.RLock()
		a, ok := agents[c.Param("id")]
		agentsMu.RUnlock()
		if !ok {
			c.JSON(404, gin.H{"error": "not found"})
			return
		}
		a.Stop()
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	r.POST("/api/agents/:id/start", func(c *gin.Context) {
		agentsMu.RLock()
		a, ok := agents[c.Param("id")]
		agentsMu.RUnlock()
		if !ok {
			c.JSON(404, gin.H{"error": "not found"})
			return
		}
		go a.Start()
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	r.GET("/api/agents/:id/status", func(c *gin.Context) {
		agentsMu.RLock()
		a, ok := agents[c.Param("id")]
		agentsMu.RUnlock()
		if !ok {
			c.JSON(404, gin.H{"error": "not found"})
			return
		}
		a.mu.Lock()
		running := a.running
		a.mu.Unlock()
		c.JSON(http.StatusOK, gin.H{
			"id":      a.ID,
			"name":    a.Name,
			"running": running,
			"skills":  a.Skills,
			"model":   a.Model,
		})
	})
		id := c.Param("id")
		var req struct {
			Name         string      `json:"name"`
			Description  string      `json:"description"`
			SystemPrompt string      `json:"system_prompt"`
			Skills       []string    `json:"skills"`
			Model        ModelConfig `json:"model"`
		}
		if err := c.BindJSON(&req); err != nil {
			c.JSON(400, gin.H{"error": "bad request"})
			return
		}
		agentsMu.Lock()
		a, ok := agents[id]
		if !ok {
			agentsMu.Unlock()
			c.JSON(404, gin.H{"error": "not found"})
			return
		}
		a.Name = req.Name
		a.Description = req.Description
		a.SystemPrompt = req.SystemPrompt
		a.Skills = req.Skills
		a.Model = req.Model
		if err := saveAgent(a); err != nil {
			agentsMu.Unlock()
			c.JSON(500, gin.H{"error": err.Error()})
			return
		}
		agentsMu.Unlock()
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})
		agentsMu.RLock()
		defer agentsMu.RUnlock()
		list := make([]*Agent, 0, len(agents))
		for _, a := range agents {
			list = append(list, a)
		}
		c.JSON(http.StatusOK, list)
	})

	r.GET("/api/agents", func(c *gin.Context) {
		agentsMu.RLock()
		defer agentsMu.RUnlock()
		list := make([]*Agent, 0, len(agents))
		for _, a := range agents {
			list = append(list, a)
		}
		c.JSON(http.StatusOK, list)
	})

	r.POST("/api/agents", func(c *gin.Context) {
		var req struct {
			Name         string         `json:"name"`
			Description  string         `json:"description"`
			SystemPrompt string         `json:"system_prompt"`
			Skills       []string       `json:"skills"`
			Model        ModelConfig    `json:"model"`
			Webhook      *WebhookConfig `json:"webhook"`
		}
		if err := c.BindJSON(&req); err != nil || req.Name == "" {
			c.JSON(400, gin.H{"error": "name required"})
			return
		}

		id := strings.ToLower(regexp.MustCompile(`[^a-z0-9\-]+`).ReplaceAllString(req.Name, "-"))
		id = strings.Trim(id, "-")
		if id == "" {
			id = fmt.Sprintf("agent-%d", time.Now().Unix())
		}

		agentsMu.Lock()
		if _, exists := agents[id]; exists {
			agentsMu.Unlock()
			c.JSON(409, gin.H{"error": "agent already exists"})
			return
		}

		a := &Agent{
			ID:           id,
			Name:         req.Name,
			Description:  req.Description,
			SystemPrompt: req.SystemPrompt,
			Skills:       req.Skills,
			Model:        req.Model,
			Webhook:      req.Webhook,
			history:      []Message{},
			stopChan:     make(chan struct{}),
			memDir:       filepath.Join(agentsDir, id, "memory"),
			vindex:       NewVectorIndex(),
		}
		if a.Model.Primary.BaseURL == "" {
			a.Model.Primary.BaseURL = "https://api.openai.com/v1"
		}
		if a.Model.Primary.Model == "" {
			a.Model.Primary.Model = "gpt-4o-mini"
		}
		if a.Model.Primary.Name == "" {
			a.Model.Primary.Name = "openai"
		}
		os.MkdirAll(a.memDir, 0755)

		if err := saveAgent(a); err != nil {
			agentsMu.Unlock()
			c.JSON(500, gin.H{"error": err.Error()})
			return
		}

		agents[id] = a
		agentsMu.Unlock()

		go a.Start()
		c.JSON(http.StatusOK, gin.H{"id": id, "ok": true})
	})
		var req struct {
			Name         string      `json:"name"`
			Description  string      `json:"description"`
			SystemPrompt string      `json:"system_prompt"`
			Skills       []string    `json:"skills"`
			Model        ModelConfig `json:"model"`
		}
		if err := c.BindJSON(&req); err != nil || req.Name == "" {
			c.JSON(400, gin.H{"error": "name required"})
			return
		}

		id := strings.ToLower(regexp.MustCompile(`[^a-z0-9\-]+`).ReplaceAllString(req.Name, "-"))
		id = strings.Trim(id, "-")
		if id == "" {
			id = fmt.Sprintf("agent-%d", time.Now().Unix())
		}

		agentsMu.Lock()
		if _, exists := agents[id]; exists {
			agentsMu.Unlock()
			c.JSON(409, gin.H{"error": "agent already exists"})
			return
		}

		a := &Agent{
			ID:           id,
			Name:         req.Name,
			Description:  req.Description,
			SystemPrompt: req.SystemPrompt,
			Skills:       req.Skills,
			Model:        req.Model,
			history:      []Message{},
			stopChan:     make(chan struct{}),
			memDir:       filepath.Join(agentsDir, id, "memory"),
			vindex:       NewVectorIndex(),
		}
		if a.Model.Primary.BaseURL == "" {
			a.Model.Primary.BaseURL = "https://api.openai.com/v1"
		}
		if a.Model.Primary.Model == "" {
			a.Model.Primary.Model = "gpt-4o-mini"
		}
		if a.Model.Primary.Name == "" {
			a.Model.Primary.Name = "openai"
		}
		os.MkdirAll(a.memDir, 0755)

		if err := saveAgent(a); err != nil {
			agentsMu.Unlock()
			c.JSON(500, gin.H{"error": err.Error()})
			return
		}

		agents[id] = a
		agentsMu.Unlock()

		go a.Start()
		c.JSON(http.StatusOK, gin.H{"id": id, "ok": true})
	})

	r.GET("/api/agents/:id/history", func(c *gin.Context) {
		agentsMu.RLock()
		a, ok := agents[c.Param("id")]
		agentsMu.RUnlock()
		if !ok {
			c.JSON(404, gin.H{"error": "not found"})
			return
		}
		a.mu.Lock()
		h := append([]Message{}, a.history...)
		a.mu.Unlock()
		c.JSON(http.StatusOK, h)
	})

	r.POST("/api/agents/:id/message", func(c *gin.Context) {
		var req struct {
			Message string `json:"message"`
		}
		if err := c.BindJSON(&req); err != nil || req.Message == "" {
			c.JSON(400, gin.H{"error": "message required"})
			return
		}
		agentsMu.RLock()
		a, ok := agents[c.Param("id")]
		agentsMu.RUnlock()
		if !ok {
			c.JSON(404, gin.H{"error": "not found"})
			return
		}
		reply, err := a.SendMessage(req.Message)
		if err != nil {
			c.JSON(500, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"reply": reply})
	})

	// Memory / Notes API
	r.GET("/api/agents/:id/notes", func(c *gin.Context) {
		agentsMu.RLock()
		a, ok := agents[c.Param("id")]
		agentsMu.RUnlock()
		if !ok {
			c.JSON(404, gin.H{"error": "not found"})
			return
		}
		c.JSON(http.StatusOK, a.ListNotes())
	})

	r.GET("/api/agents/:id/notes/:name", func(c *gin.Context) {
		agentsMu.RLock()
		a, ok := agents[c.Param("id")]
		agentsMu.RUnlock()
		if !ok {
			c.JSON(404, gin.H{"error": "not found"})
			return
		}
		content, err := a.ReadNote(c.Param("name"))
		if err != nil {
			c.JSON(404, gin.H{"error": "note not found"})
			return
		}
		c.JSON(http.StatusOK, gin.H{"name": c.Param("name"), "content": content})
	})

	r.POST("/api/agents/:id/notes", func(c *gin.Context) {
		var req struct {
			Name    string `json:"name"`
			Content string `json:"content"`
		}
		if err := c.BindJSON(&req); err != nil || req.Content == "" {
			c.JSON(400, gin.H{"error": "content required"})
			return
		}
		agentsMu.RLock()
		a, ok := agents[c.Param("id")]
		agentsMu.RUnlock()
		if !ok {
			c.JSON(404, gin.H{"error": "not found"})
			return
		}
		if err := a.WriteNote(req.Name, req.Content); err != nil {
			c.JSON(500, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	r.DELETE("/api/agents/:id/notes/:name", func(c *gin.Context) {
		agentsMu.RLock()
		a, ok := agents[c.Param("id")]
		agentsMu.RUnlock()
		if !ok {
			c.JSON(404, gin.H{"error": "not found"})
			return
		}
		if err := a.DeleteNote(c.Param("name")); err != nil {
			c.JSON(500, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	r.GET("/api/agents/:id/index", func(c *gin.Context) {
		agentsMu.RLock()
		a, ok := agents[c.Param("id")]
		agentsMu.RUnlock()
		if !ok {
			c.JSON(404, gin.H{"error": "not found"})
			return
		}
		c.JSON(http.StatusOK, gin.H{"count": a.vindex.Count()})
	})

	// Inter-agent messaging
	r.POST("/api/agents/:id/send", func(c *gin.Context) {
		var req struct {
			To      string `json:"to"`
			Message string `json:"message"`
		}
		if err := c.BindJSON(&req); err != nil || req.To == "" || req.Message == "" {
			c.JSON(400, gin.H{"error": "to and message required"})
			return
		}
		from := c.Param("id")
		if err := SendToAgent(from, req.To, req.Message); err != nil {
			c.JSON(404, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	// Inject Kafka/Redpanda-like event
	r.POST("/webhook/:agentId/:secret", func(c *gin.Context) {
		agentID := c.Param("agentId")
		secret := c.Param("secret")

		agentsMu.RLock()
		a, ok := agents[agentID]
		agentsMu.RUnlock()
		if !ok {
			c.JSON(404, gin.H{"error": "agent not found"})
			return
		}
		if a.Webhook == nil || a.Webhook.Secret != secret {
			c.JSON(401, gin.H{"error": "invalid secret"})
			return
		}

		var payload map[string]interface{}
		if err := c.BindJSON(&payload); err != nil {
			c.JSON(400, gin.H{"error": "bad json"})
			return
		}

		a.handleWebhook(payload)
		c.JSON(http.StatusOK, gin.H{"ok": true, "received": true})
	})

	r.POST("/api/agents/:id/tools", func(c *gin.Context) {
		id := c.Param("id")
		var tool Tool
		if err := c.BindJSON(&tool); err != nil || tool.Name == "" || tool.URL == "" {
			c.JSON(400, gin.H{"error": "name and url required"})
			return
		}
		agentsMu.Lock()
		a, ok := agents[id]
		if !ok {
			agentsMu.Unlock()
			c.JSON(404, gin.H{"error": "not found"})
			return
		}
		a.Tools = append(a.Tools, tool)
		saveAgent(a)
		agentsMu.Unlock()
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	r.POST("/api/agents/:id/call-tool", func(c *gin.Context) {
		id := c.Param("id")
		var req struct {
			Name string                 `json:"name"`
			Args map[string]interface{} `json:"args"`
		}
		if err := c.BindJSON(&req); err != nil || req.Name == "" {
			c.JSON(400, gin.H{"error": "name required"})
			return
		}
		agentsMu.RLock()
		a, ok := agents[id]
		agentsMu.RUnlock()
		if !ok {
			c.JSON(404, gin.H{"error": "not found"})
			return
		}
		result, err := a.callExternalTool(req.Name, req.Args)
		if err != nil {
			c.JSON(500, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"result": result})
	})
		var req struct {
			Source  string `json:"source"`
			Payload string `json:"payload"`
		}
		if err := c.BindJSON(&req); err != nil || req.Payload == "" {
			c.JSON(400, gin.H{"error": "payload required"})
			return
		}
		agentsMu.RLock()
		a, ok := agents[c.Param("id")]
		agentsMu.RUnlock()
		if !ok {
			c.JSON(404, gin.H{"error": "not found"})
			return
		}
		if req.Source == "" {
			req.Source = "kafka"
		}
		a.HandleEvent(req.Source, req.Payload)
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	r.GET("/api/skills", func(c *gin.Context) {
		c.JSON(http.StatusOK, listSkills())
	})

	log.Println("Agent Manager (Go) listening on :8080")
	log.Println("Agents are running persistently in background")
	r.Run(":8080")
}
