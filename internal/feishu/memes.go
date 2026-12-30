package feishu

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
)

const (
	memeCubSearchURL = "https://memecub.com/api/v1/search"
	klipyAPIBase     = "https://api.klipy.com/api/v1"
	ruseoSogouURL    = "https://api.ruseo.cn/api/sogou_bqb"
	apihzBQBURL      = "https://cn.apihz.cn/api/img/apihzbqb.php"
	memeUserAgent    = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

var memeRoundRobinCounter atomic.Uint64

// MemeEntry represents a resolved local or downloaded online meme image ready to upload to Feishu.
type MemeEntry struct {
	Name   string `json:"name"`
	Path   string `json:"path"`
	Source string `json:"source"` // "local" | "memecub" | "klipy" | "ruseo" | "apihz"
}

type onlineMemeHit struct {
	URL    string
	Title  string
	Source string
}

// PickMeme selects a matching local meme image from memeDir when query is non-empty,
// or a random local meme when query is empty. Returning nil on unmatched non-empty queries
// lets PickMemeSmart fall back to online keyword search instead of sending an unrelated image.
func PickMeme(memeDir, query string) *MemeEntry {
	entries, err := os.ReadDir(memeDir)
	if err != nil || len(entries) == 0 {
		return nil
	}
	var all, matched []MemeEntry
	q := strings.ToLower(strings.TrimSpace(query))
	for _, e := range entries {
		if e.IsDir() || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		ext := strings.ToLower(filepath.Ext(e.Name()))
		switch ext {
		case ".png", ".jpg", ".jpeg", ".gif", ".webp":
		default:
			continue
		}
		item := MemeEntry{
			Name:   strings.TrimSuffix(e.Name(), ext),
			Path:   filepath.Join(memeDir, e.Name()),
			Source: "local",
		}
		all = append(all, item)
		if q != "" && strings.Contains(strings.ToLower(item.Name), q) {
			matched = append(matched, item)
		}
	}
	pool := matched
	if q == "" {
		pool = all
	}
	if len(pool) == 0 {
		return nil
	}
	pick := pool[rand.Intn(len(pool))]
	return &pick
}

// PickMemeSmart chooses between local ~/.bot-hub/memes/ and online providers (MemeCub, KLIPY,
// Ruseo Sogou, ApiHZ) using the configured strategy and weights. Zero API keys are hardcoded;
// MemeCub's public search works without a key while other providers activate once the user
// enters their own API key.
func PickMemeSmart(ctx context.Context, cfg *config.Config, memeDir, cacheDir, query string) *MemeEntry {
	if cfg == nil {
		return PickMeme(memeDir, query)
	}
	wantOnline := false
	switch cfg.Memes.Strategy {
	case "fallback":
		wantOnline = false
	case "round_robin":
		wantOnline = memeRoundRobinCounter.Add(1)%2 == 0
	default: // weighted
		lw := cfg.Memes.LocalWeight
		ow := cfg.Memes.OnlineWeight
		if lw <= 0 {
			lw = 3
		}
		if ow <= 0 {
			ow = 1
		}
		wantOnline = rand.Intn(lw+ow) >= lw
	}

	if wantOnline {
		if online := pickOnlineMeme(ctx, cfg, cacheDir, query); online != nil {
			return online
		}
		return PickMeme(memeDir, query)
	}
	if local := PickMeme(memeDir, query); local != nil {
		return local
	}
	return pickOnlineMeme(ctx, cfg, cacheDir, query)
}

func buildMemeHTTPClient(cfg *config.Config, timeout time.Duration) *http.Client {
	tr := &http.Transport{}
	px := ""
	if cfg != nil {
		pxSnap := cfg.ProxySnapshot()
		px = strings.TrimSpace(pxSnap.HTTPSProxy)
		if px == "" {
			px = strings.TrimSpace(pxSnap.HTTPProxy)
		}
	}
	if px == "" {
		for _, k := range []string{"HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy"} {
			if v := strings.TrimSpace(os.Getenv(k)); v != "" {
				px = v
				break
			}
		}
	}
	if px == "" {
		for _, port := range []int{7901, 7890, 7897, 1087} {
			addr := fmt.Sprintf("127.0.0.1:%d", port)
			if c, err := net.DialTimeout("tcp", addr, 150*time.Millisecond); err == nil {
				_ = c.Close()
				px = "http://" + addr
				break
			}
		}
	}
	if px != "" {
		if u, err := url.Parse(px); err == nil {
			tr.Proxy = http.ProxyURL(u)
		}
	} else {
		tr.Proxy = http.ProxyFromEnvironment
	}
	return &http.Client{Timeout: timeout, Transport: tr}
}

func pickOnlineMeme(ctx context.Context, cfg *config.Config, cacheDir, query string) *MemeEntry {
	q := strings.TrimSpace(query)
	if q == "" {
		return nil
	}
	if len([]rune(q)) > 16 {
		q = string([]rune(q)[:16])
	}
	client := buildMemeHTTPClient(cfg, 8*time.Second)

	var hits []onlineMemeHit
	switch strings.ToLower(strings.TrimSpace(cfg.Memes.OnlineProvider)) {
	case "klipy":
		if k := strings.TrimSpace(cfg.Memes.KlipyAPIKey); k != "" {
			hits = searchKlipy(ctx, client, q, k)
		}
	case "ruseo":
		if k := strings.TrimSpace(cfg.Memes.RuseoAPIKey); k != "" {
			hits = searchRuseo(ctx, client, q, k)
		}
	case "apihz":
		if id, k := strings.TrimSpace(cfg.Memes.ApiHZID), strings.TrimSpace(cfg.Memes.ApiHZKey); id != "" && k != "" {
			hits = searchApiHZ(ctx, client, q, id, k)
		}
	default: // "memecub" (free public search + optional Bearer token)
		hits = searchMemeCub(ctx, client, q, strings.TrimSpace(cfg.Memes.MemeCubToken))
	}
	if len(hits) == 0 {
		return nil
	}
	hit := hits[rand.Intn(len(hits))]
	if localPath, err := downloadMemeImage(ctx, client, cacheDir, hit.URL); err == nil && localPath != "" {
		return &MemeEntry{
			Name:   hit.Title,
			Path:   localPath,
			Source: hit.Source,
		}
	}
	return nil
}

func searchMemeCub(ctx context.Context, client *http.Client, query, token string) []onlineMemeHit {
	u := memeCubSearchURL + "?q=" + url.QueryEscape(query) + "&limit=5"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil
	}
	req.Header.Set("User-Agent", "bot-hub/1.0")
	req.Header.Set("Accept", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	var payload struct {
		Data []struct {
			URL     string `json:"url"`
			TitleZH string `json:"title_zh"`
			Title   string `json:"title"`
		} `json:"data"`
	}
	if json.NewDecoder(resp.Body).Decode(&payload) != nil {
		return nil
	}
	var zhHits, fallbackHits []onlineMemeHit
	for _, it := range payload.Data {
		if strings.HasPrefix(it.URL, "http://") || strings.HasPrefix(it.URL, "https://") {
			titleZH := strings.TrimSpace(it.TitleZH)
			if titleZH != "" {
				zhHits = append(zhHits, onlineMemeHit{URL: it.URL, Title: titleZH, Source: "memecub"})
				continue
			}
			title := strings.TrimSpace(it.Title)
			if title == "" {
				title = query
			}
			fallbackHits = append(fallbackHits, onlineMemeHit{URL: it.URL, Title: title, Source: "memecub"})
		}
	}
	if len(zhHits) > 0 {
		return zhHits
	}
	return fallbackHits
}

func searchKlipy(ctx context.Context, client *http.Client, query, apiKey string) []onlineMemeHit {
	var out []onlineMemeHit
	for _, kind := range []string{"stickers", "gifs"} {
		params := url.Values{
			"q":           {query},
			"page":        {"1"},
			"per_page":    {"5"},
			"customer_id": {"bot_hub"},
			"locale":      {"zh_CN"},
		}
		u := fmt.Sprintf("%s/%s/%s/search?%s", klipyAPIBase, url.PathEscape(apiKey), kind, params.Encode())
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			continue
		}
		req.Header.Set("User-Agent", memeUserAgent)
		req.Header.Set("Accept", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			continue
		}
		var raw map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&raw)
		_ = resp.Body.Close()
		for _, imgURL := range extractKlipyURLs(raw) {
			out = append(out, onlineMemeHit{URL: imgURL, Title: query, Source: "klipy"})
		}
		if len(out) >= 5 {
			break
		}
	}
	return out
}

func extractKlipyURLs(raw map[string]any) []string {
	var items []any
	if d, ok := raw["data"].(map[string]any); ok {
		if arr, ok := d["data"].([]any); ok {
			items = arr
		}
	} else if arr, ok := raw["data"].([]any); ok {
		items = arr
	}
	var out []string
	for _, it := range items {
		m, ok := it.(map[string]any)
		if !ok {
			continue
		}
		fileObj, ok := m["file"].(map[string]any)
		if !ok {
			continue
		}
		found := ""
		for _, sz := range []string{"sm", "md", "hd", "xs"} {
			fm, ok := fileObj[sz].(map[string]any)
			if !ok {
				continue
			}
			for _, f := range []string{"gif", "webp", "png", "jpg"} {
				if entry, ok := fm[f].(map[string]any); ok {
					if u, _ := entry["url"].(string); strings.HasPrefix(u, "http") {
						found = u
						break
					}
				}
			}
			if found != "" {
				break
			}
		}
		if found != "" {
			out = append(out, found)
		}
	}
	return out
}

func searchRuseo(ctx context.Context, client *http.Client, query, apiKey string) []onlineMemeHit {
	params := url.Values{"key": {apiKey}, "words": {query}, "page": {"1"}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, ruseoSogouURL+"?"+params.Encode(), nil)
	if err != nil {
		return nil
	}
	req.Header.Set("User-Agent", memeUserAgent)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-API-Key", apiKey)
	resp, err := client.Do(req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	var raw any
	if json.NewDecoder(resp.Body).Decode(&raw) != nil {
		return nil
	}
	var out []onlineMemeHit
	for _, u := range extractAnyImageURLs(raw, 5) {
		out = append(out, onlineMemeHit{URL: u, Title: query, Source: "ruseo"})
	}
	return out
}

func searchApiHZ(ctx context.Context, client *http.Client, query, userID, apiKey string) []onlineMemeHit {
	q := query
	if len([]rune(q)) > 10 {
		q = string([]rune(q)[:10])
	}
	params := url.Values{
		"id":    {userID},
		"key":   {apiKey},
		"type":  {"2"},
		"words": {q},
		"page":  {"1"},
		"limit": {"5"},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, apihzBQBURL+"?"+params.Encode(), nil)
	if err != nil {
		return nil
	}
	req.Header.Set("User-Agent", memeUserAgent)
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	var raw any
	if json.NewDecoder(resp.Body).Decode(&raw) != nil {
		return nil
	}
	var out []onlineMemeHit
	for _, u := range extractAnyImageURLs(raw, 5) {
		out = append(out, onlineMemeHit{URL: u, Title: q, Source: "apihz"})
	}
	return out
}

func extractAnyImageURLs(v any, limit int) []string {
	var out []string
	seen := map[string]struct{}{}
	var walk func(any)
	walk = func(node any) {
		if len(out) >= limit {
			return
		}
		switch x := node.(type) {
		case string:
			s := strings.TrimSpace(x)
			if (strings.HasPrefix(s, "http://") || strings.HasPrefix(s, "https://")) && len(s) < 1024 {
				if _, ok := seen[s]; !ok {
					seen[s] = struct{}{}
					out = append(out, s)
				}
			}
		case []any:
			for _, it := range x {
				walk(it)
			}
		case map[string]any:
			for _, k := range []string{"url", "img", "image", "src", "res", "data", "list", "items"} {
				if sub, ok := x[k]; ok {
					walk(sub)
				}
			}
		}
	}
	walk(v)
	return out
}

func downloadMemeImage(ctx context.Context, client *http.Client, cacheDir, imgURL string) (string, error) {
	if err := os.MkdirAll(cacheDir, 0o700); err != nil {
		return "", err
	}
	h := sha1.Sum([]byte(imgURL))
	base := hex.EncodeToString(h[:8])
	ext := ".png"
	low := strings.ToLower(imgURL)
	switch {
	case strings.Contains(low, ".gif"):
		ext = ".gif"
	case strings.Contains(low, ".webp"):
		ext = ".webp"
	case strings.Contains(low, ".jpg") || strings.Contains(low, ".jpeg"):
		ext = ".jpg"
	}
	dst := filepath.Join(cacheDir, base+ext)
	if info, err := os.Stat(dst); err == nil && info.Size() > 100 {
		return dst, nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, imgURL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", memeUserAgent)
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("download meme http %d", resp.StatusCode)
	}
	const maxMemeBytes = 10 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxMemeBytes+1))
	if err != nil || len(data) < 100 || len(data) > maxMemeBytes {
		return "", fmt.Errorf("invalid or oversized meme image")
	}
	tmp := dst + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	return dst, nil
}
